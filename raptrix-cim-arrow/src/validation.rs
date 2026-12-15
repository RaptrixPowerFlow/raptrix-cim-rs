// Copyright (c) 2026 Raptrix Power
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Cross-table constraints on logical rows, shared by reads, writes and patches.
use std::collections::{HashMap, HashSet};

use anyhow::{Context, Result, ensure};
use arrow::array::{Array, DictionaryArray, Int32Array, StringArray};
use arrow::datatypes::Int32Type;
use arrow::record_batch::RecordBatch;

use crate::io::optional_groups;
use crate::schema::*;
use crate::{
    SequenceFkContext, validate_contingency_sequences_batch, validate_dc_converters,
    validate_facility_memberships,
};

// A dictionary index is local to one array. Borrow the decoded names for the
// lifetime of the batch so large FK checks don't allocate one String per row.
fn names<'a>(batch: &'a RecordBatch, field: &str) -> Result<impl Iterator<Item = Result<&'a str>>> {
    let ids = batch
        .column_by_name(field)
        .context("missing identity column")?
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .context("expected Int32 dictionary")?;
    let values = ids
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected Utf8 values")?;
    Ok(ids.keys().iter().enumerate().map(move |(row, key)| {
        let key = key.context("null identity")? as usize;
        ensure!(
            key < values.len() && values.is_valid(key),
            "invalid identity at row {row}"
        );
        let value = values.value(key);
        ensure!(!value.trim().is_empty(), "blank identity at row {row}");
        Ok(value)
    }))
}

fn unique_names<'a>(batch: &'a RecordBatch, field: &str) -> Result<HashSet<&'a str>> {
    let mut keys = HashSet::with_capacity(batch.num_rows());
    for id in names(batch, field)? {
        ensure!(keys.insert(id?), "duplicate {field}");
    }
    Ok(keys)
}

fn integers<'a>(batch: &'a RecordBatch, column: &str) -> Result<&'a Int32Array> {
    batch
        .column_by_name(column)
        .context("missing key column")?
        .as_any()
        .downcast_ref()
        .context("expected Int32 key")
}

fn check_shunts(
    parents: &RecordBatch,
    banks: &RecordBatch,
    solved: Option<&RecordBatch>,
) -> Result<()> {
    let ids = unique_names(parents, "shunt_id").context("switched_shunts.shunt_id")?;
    for child in [Some(banks), solved].into_iter().flatten() {
        for (row, key) in names(child, "shunt_id")?.enumerate() {
            ensure!(
                ids.contains(key?),
                "shunt_id at row {row} not found in switched_shunts"
            );
        }
    }
    Ok(())
}

pub(crate) fn validate_relations(
    tables: &HashMap<&str, &RecordBatch>,
    metadata: &HashMap<String, String>,
) -> Result<()> {
    let populated = |name: &str| tables.get(name).is_some_and(|b| b.num_rows() != 0);
    ensure!(
        !metadata.contains_key("raptrix.features.dc_converters"),
        "dc_converters is required, not a feature"
    );
    for group in optional_groups(&Default::default()) {
        let present = group
            .tables
            .iter()
            .filter(|&&name| tables.contains_key(name))
            .count();
        ensure!(
            present == 0 || present == group.tables.len(),
            "incomplete optional group {:?}",
            group.tables
        );
        if let Some(flag) = group.feature {
            let enabled = metadata.get(flag).is_some_and(|s| s == "true");
            ensure!(
                enabled == group.tables.iter().any(|&name| populated(name)),
                "{flag} does not match logical rows in {:?}",
                group.tables
            );
        }
    }
    for (child, parent) in [
        (TABLE_FACTS_SOLVED, TABLE_FACTS_DEVICES),
        (TABLE_TOPOLOGY_CHANGES, TABLE_PROTECTION_CONTINGENCIES),
    ] {
        ensure!(
            !populated(child) || populated(parent),
            "{child} requires {parent}"
        );
    }
    validate_dc_converters(tables[TABLE_DC_LINES_2W], tables[TABLE_DC_CONVERTERS])?;
    check_shunts(
        tables[TABLE_SWITCHED_SHUNTS],
        tables[TABLE_SWITCHED_SHUNT_BANKS],
        tables.get(TABLE_SWITCHED_SHUNTS_SOLVED).copied(),
    )?;
    if let Some(batch) = tables.get(TABLE_FACILITY_MEMBERSHIPS) {
        validate_facility_memberships(batch, tables)?;
    }
    if let Some(batch) = tables.get(TABLE_SAL_PROVENANCE) {
        ensure!(batch.num_rows() <= 1, "sal_provenance is case-level");
    }
    let ids = unique_names(tables[TABLE_CONTINGENCIES], "contingency_id")?;
    if populated(TABLE_CONTINGENCY_OUTCOMES) {
        ensure!(
            metadata
                .get(METADATA_KEY_CASE_MODE)
                .is_some_and(|s| s == "solved_snapshot")
                && metadata
                    .get(METADATA_KEY_SOLVED_STATE_PRESENCE)
                    .is_some_and(|s| s == "actual_solved"),
            "contingency_outcomes require an actual solved snapshot"
        );
        let outcomes = unique_names(tables[TABLE_CONTINGENCY_OUTCOMES], "contingency_id")?;
        ensure!(
            outcomes.is_subset(&ids),
            "contingency_outcomes reference unknown contingency_id"
        );
    }
    if let Some(batch) = tables.get(TABLE_CONTINGENCY_SEQUENCES) {
        let keys = ids.into_iter().map(str::to_owned).collect();
        validate_contingency_sequences_batch(
            batch,
            &SequenceFkContext {
                contingency_ids: Some(&keys),
                element_counts: None,
            },
        )?;
    }
    let mut changes = HashSet::new();
    if let Some(delta) = tables.get(TABLE_TOPOLOGY_CHANGES) {
        for id in integers(delta, "topology_change_id")?.iter() {
            ensure!(
                changes.insert(id.context("null topology_change_id")?),
                "duplicate topology_change_id"
            );
        }
    }
    if let Some(events) = tables.get(TABLE_PROTECTION_CONTINGENCIES) {
        for id in integers(events, "topology_change_id")?.iter().flatten() {
            ensure!(changes.contains(&id), "unknown topology_change_id {id}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};
    use std::sync::Arc;

    fn shunts(ids: &[Option<&str>]) -> RecordBatch {
        let column: DictionaryArray<Int32Type> = ids.iter().copied().collect();
        let schema = Schema::new(vec![Field::new(
            "shunt_id",
            column.data_type().clone(),
            true,
        )]);
        RecordBatch::try_new(Arc::new(schema), vec![Arc::new(column)]).unwrap()
    }

    #[test]
    fn joins_decoded_ids_not_codes_or_positions() {
        let parents = shunts(&[Some("A"), Some("B")]);
        let banks = shunts(&[Some("B"), Some("B"), Some("A")]);
        check_shunts(&parents, &banks, None).unwrap();
        assert!(check_shunts(&parents, &shunts(&[Some("X")]), None).is_err());
        assert!(check_shunts(&banks, &parents, None).is_err());
        for id in [None, Some("  ")] {
            assert!(check_shunts(&shunts(&[id]), &shunts(&[]), None).is_err());
            assert!(check_shunts(&parents, &shunts(&[id]), None).is_err());
        }
    }
}
