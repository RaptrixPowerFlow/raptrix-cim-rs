// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Patch-based RPF re-export: source file + solver patch → lossless output.
//!
//! See `docs/schema-contract.md` § Table Ownership.

use std::collections::HashMap;
use std::fs::File;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use arrow::array::{Array, ArrayRef, BooleanBufferBuilder, StructArray, new_null_array};
use arrow::buffer::NullBuffer;
use arrow::compute::concat;
use arrow::datatypes::Schema;
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use memmap2::MmapOptions;

use crate::io::{
    RootWriteOptions, ipc_write_options_from_env, root_rpf_schema_with_options,
    row_count_metadata_key, validate_supported_rpf_version,
};
use crate::schema::{
    BRANDING, METADATA_KEY_BRANDING, METADATA_KEY_CASE_MODE, METADATA_KEY_RPF_VERSION,
    METADATA_KEY_SOLVED_STATE_PRESENCE, METADATA_KEY_VERSION, RPF_VERSION, TABLE_BUSES_SOLVED,
    TABLE_CONTINGENCY_OUTCOMES, TABLE_METADATA, TableOwnership, all_table_schemas,
    is_solver_root_metadata_key, table_ownership,
};

// Use the writer's ordering and types for both inputs, including optional
// tables that might be ignored by the ownership merge.
fn full_contract() -> Schema {
    root_rpf_schema_with_options(&RootWriteOptions {
        include_node_breaker_detail: true,
        include_connectivity_groups: true,
        include_diagram_layout: true,
        include_solved_state: true,
        include_facts_devices: true,
        include_facts_solved: true,
        include_computational_load_profiles: true,
        include_protection_contingencies: true,
        include_topology_changes: true,
        include_remedial_action_schemes: true,
        include_contingency_island_analysis: true,
        include_contingency_sequences: true,
        include_facility_memberships: true,
        include_contingency_outcomes: true,
        include_sal_provenance: true,
        include_model_upgrade_audit: true,
        include_scenario_context: true,
        include_q_limits_solved: true,
        include_feasibility_certificate_buses: true,
        ..Default::default()
    })
}

fn open_root_rpf(path: &Path, contract: &Schema) -> Result<RecordBatch> {
    let file = File::open(path)
        .with_context(|| format!("failed to open .rpf file at {}", path.display()))?;
    let mmap = unsafe { MmapOptions::new().map(&file) }
        .with_context(|| format!("failed to memory-map .rpf file at {}", path.display()))?;

    let mut reader = FileReader::try_new(Cursor::new(mmap), None).with_context(|| {
        format!(
            "failed to open Arrow IPC file reader for {}",
            path.display()
        )
    })?;

    let schema = reader.schema();
    validate_supported_rpf_version(schema.metadata())?;
    let stamp = schema
        .metadata()
        .get(METADATA_KEY_RPF_VERSION)
        .or_else(|| schema.metadata().get(METADATA_KEY_VERSION));
    for key in [METADATA_KEY_RPF_VERSION, METADATA_KEY_VERSION] {
        if let Some(value) = reader.custom_metadata().get(key)
            && Some(value) != stamp
        {
            bail!("conflicting RPF schema and footer values for '{key}'");
        }
    }
    if reader.num_batches() != 1 {
        bail!(
            "expected one RPF root record batch, found {}",
            reader.num_batches()
        );
    }
    for (name, _) in all_table_schemas() {
        if schema.index_of(name).is_err() {
            bail!("missing required RPF table '{name}'");
        }
    }
    for field in schema.fields() {
        if field.name() == "dynamics" {
            bail!("invalid RPF root table alias 'dynamics'");
        }
        if let Ok(expected) = contract.field_with_name(field.name())
            && (!field.is_nullable() || field.data_type() != expected.data_type())
        {
            bail!("noncanonical RPF schema for table '{}'", field.name());
        }
    }
    for key in schema.metadata().keys() {
        if let Some(name) = key.strip_prefix("rpf.rows.")
            && schema.index_of(name).is_err()
        {
            bail!("row count for absent table '{name}'");
        }
    }

    reader
        .next()
        .context("RPF file did not contain a root record batch")?
        .with_context(|| format!("failed reading root record batch from {}", path.display()))
}

fn logical_tables(root: &RecordBatch) -> Result<HashMap<&str, RecordBatch>> {
    let schema = root.schema_ref();
    let mut tables = HashMap::with_capacity(root.num_columns());
    for (field, column) in schema.fields().iter().zip(root.columns()) {
        let name = field.name().as_str();
        let array = column
            .as_any()
            .downcast_ref::<StructArray>()
            .with_context(|| format!("root table '{name}' is not a struct"))?;
        let valid_rows = array.len() - array.null_count();
        let rows = schema
            .metadata()
            .get(&row_count_metadata_key(name))
            .with_context(|| format!("missing logical row count for '{name}'"))?
            .parse::<usize>()
            .with_context(|| format!("invalid logical row count for '{name}'"))?;
        if rows != valid_rows
            || array
                .nulls()
                .is_some_and(|n| n.slice(0, rows).null_count() != 0)
        {
            bail!("logical row count {rows} for '{name}' disagrees with root padding");
        }
        if name == TABLE_METADATA && rows > 1 {
            bail!("metadata must contain at most one logical row");
        }
        let columns = array.columns().iter().map(|c| c.slice(0, rows)).collect();
        let table = RecordBatch::try_new_with_options(
            Arc::new(Schema::new(array.fields().clone())),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )
        .with_context(|| format!("invalid logical rows in '{name}'"))?;
        if tables.insert(name, table).is_some() {
            bail!("duplicate RPF root table '{name}'");
        }
    }
    Ok(tables)
}

fn pad_struct_array(table: &RecordBatch, max_rows: usize) -> Result<ArrayRef> {
    let rows = table.num_rows();
    if rows == max_rows {
        return Ok(Arc::new(StructArray::from(table.clone())));
    }
    if rows == 0 {
        return Ok(Arc::new(StructArray::new_null(
            table.schema_ref().fields().clone(),
            max_rows,
        )));
    }
    let mut padded_columns: Vec<ArrayRef> = Vec::with_capacity(table.num_columns());
    for column in table.columns() {
        let null_tail = new_null_array(column.data_type(), max_rows - rows);
        let concatenated = concat(&[column.as_ref(), null_tail.as_ref()])
            .context("failed to pad struct column for root assembly")?;
        padded_columns.push(concatenated);
    }
    let mut validity = BooleanBufferBuilder::new(max_rows);
    validity.append_n(rows, true);
    validity.append_n(max_rows - rows, false);
    Ok(Arc::new(StructArray::try_new_with_length(
        table.schema_ref().fields().clone(),
        padded_columns,
        Some(NullBuffer::new(validity.finish())),
        max_rows,
    )?))
}

fn merge_metadata_batches(source: &RecordBatch, patch: &RecordBatch) -> Result<RecordBatch> {
    if patch.num_rows() == 0 {
        return Ok(source.clone());
    }
    if source.num_rows() == 0 {
        return Ok(patch.clone());
    }
    // Both inputs were checked against the same ordered metadata schema.
    let columns = source
        .columns()
        .iter()
        .zip(patch.columns())
        .map(|(old, new)| {
            if new.is_null(0) {
                old.clone()
            } else {
                new.clone()
            }
        })
        .collect();
    RecordBatch::try_new(source.schema(), columns)
        .context("failed to build merged metadata RecordBatch")
}

fn refresh_features(
    tables: &mut HashMap<&str, &RecordBatch>,
    metadata: &mut HashMap<String, String>,
    inputs: [(&HashMap<&str, RecordBatch>, &HashMap<String, String>); 2],
) -> Result<()> {
    use crate::schema::*;

    // Keep structural companions of populated groups (e.g. zero generators
    // for a seed-only bus table). Unknown extensions and stub markers are
    // deliberately outside this registry, even when they contain zero rows.
    let mut group = |names: &[&str], flag: Option<&str>| -> Result<()> {
        let populated = names
            .iter()
            .any(|&name| tables.get(name).is_some_and(|b| b.num_rows() != 0));
        if !populated {
            for &name in names {
                tables.remove(name);
            }
        }
        if let Some(flag) = flag {
            for (input, meta) in inputs {
                if meta.get(flag).is_some_and(|v| v == "true")
                    && !names
                        .iter()
                        .any(|&name| input.get(name).is_some_and(|b| b.num_rows() > 0))
                {
                    bail!("'{flag}' claims an absent or empty optional group");
                }
            }
            if populated {
                metadata.insert(flag.into(), "true".into());
            } else {
                metadata.remove(flag);
            }
        }
        Ok(())
    };
    for spec in crate::io::optional_groups(&Default::default()) {
        group(spec.tables, spec.feature)?;
    }
    metadata.remove(METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE);
    if tables.contains_key(TABLE_FACTS_DEVICES) {
        let value = if tables.contains_key(TABLE_FACTS_SOLVED) {
            "actual_solved"
        } else {
            "not_available"
        };
        metadata.insert(
            METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE.into(),
            value.into(),
        );
    }
    if !tables.contains_key(TABLE_PROTECTION_CONTINGENCIES) {
        metadata.remove(METADATA_KEY_PROTECTION_FIDELITY);
    }
    if !tables.contains_key(TABLE_REMEDIAL_ACTION_SCHEMES) {
        metadata.remove(METADATA_KEY_RAS_SCHEMA_MODE);
    }
    Ok(())
}

/// Applies a solver patch onto a source `.rpf`, writing a new file.
///
/// - Converter-owned tables always come from `source_path` (including unknown tables).
/// - Solver-owned tables come from `patch_path` when present.
/// - A fresh base solve invalidates prior contingency outcomes, even when
///   the patch contains no outcomes. A copied case label alone does not.
/// - `metadata` is merged column-wise (patch non-null wins).
/// - Solver file-level keys overlay the source; row counts and feature flags are rebuilt.
///
/// `patch_path` may be a full core export; converter-owned tables inside it are ignored.
pub fn apply_rpf_patch(
    source_path: impl AsRef<Path>,
    patch_path: impl AsRef<Path>,
    output_path: impl AsRef<Path>,
) -> Result<()> {
    let source_path = source_path.as_ref();
    let patch_path = patch_path.as_ref();
    let output_path = output_path.as_ref();

    let contract = full_contract();
    let source = open_root_rpf(source_path, &contract).context("invalid source RPF")?;
    let patch = open_root_rpf(patch_path, &contract).context("invalid patch RPF")?;
    let source_tables = logical_tables(&source).context("invalid source tables")?;
    let patch_tables = logical_tables(&patch).context("invalid patch tables")?;
    let patch_meta = patch.schema_ref().metadata();
    let mut metadata = source.schema_ref().metadata().clone();
    for (key, value) in patch_meta {
        if is_solver_root_metadata_key(key)
            || (!key.starts_with("raptrix.features.") && !metadata.contains_key(key))
        {
            metadata.insert(key.clone(), value.clone());
        }
    }
    let merged = merge_metadata_batches(
        &source_tables[TABLE_METADATA],
        &patch_tables[TABLE_METADATA],
    )?;
    let mut tables: HashMap<_, _> = source_tables
        .iter()
        .map(|(&name, table)| (name, table))
        .collect();
    tables.insert(TABLE_METADATA, &merged);

    // Only patch-local state can establish a new solve. Padded rows, inherited
    // state and warm-start voltages are not post-solve results.
    let fresh_solve = patch_meta
        .get(METADATA_KEY_SOLVED_STATE_PRESENCE)
        .is_some_and(|s| s == "actual_solved")
        && patch_tables
            .get(TABLE_BUSES_SOLVED)
            .is_some_and(|b| b.num_rows() > 0);
    let planning = metadata
        .get(METADATA_KEY_CASE_MODE)
        .is_some_and(|s| s != "solved_snapshot")
        || metadata
            .get(METADATA_KEY_SOLVED_STATE_PRESENCE)
            .is_some_and(|s| s != "actual_solved");
    if fresh_solve || planning {
        tables.remove(TABLE_CONTINGENCY_OUTCOMES);
    }
    for (&name, table) in &patch_tables {
        // An empty sidecar is equivalent to omission. Only a fresh solve
        // or planning transition above invalidates the retained outcomes.
        if name == TABLE_CONTINGENCY_OUTCOMES && table.num_rows() == 0 {
            continue;
        }
        if table_ownership(name) == TableOwnership::Solver {
            tables.insert(name, table);
        }
    }

    metadata
        .retain(|key, _| !key.starts_with("rpf.rows.") && key != "raptrix.features.dc_converters");
    metadata.insert(METADATA_KEY_BRANDING.into(), BRANDING.into());
    metadata.insert(METADATA_KEY_VERSION.into(), RPF_VERSION.into());
    metadata.insert(METADATA_KEY_RPF_VERSION.into(), RPF_VERSION.into());
    refresh_features(
        &mut tables,
        &mut metadata,
        [
            (&source_tables, source.schema_ref().metadata()),
            (&patch_tables, patch_meta),
        ],
    )?;
    for (&name, table) in &tables {
        metadata.insert(row_count_metadata_key(name), table.num_rows().to_string());
    }
    crate::validation::validate_relations(&tables, &metadata)?;

    // Known tables use writer order. Carry extension fields (including their
    // custom field metadata) after them in the source's relative order.
    let extensions = source
        .schema_ref()
        .fields()
        .iter()
        .filter(|field| contract.index_of(field.name()).is_err());
    let max_rows = tables
        .values()
        .map(|table| table.num_rows())
        .max()
        .unwrap_or(0);
    let mut out_fields = Vec::with_capacity(tables.len());
    let mut out_columns = Vec::with_capacity(tables.len());
    for field in contract.fields().iter().chain(extensions) {
        if let Some(table) = tables.get(field.name().as_str()) {
            out_fields.push(field.as_ref().clone().with_nullable(true));
            out_columns.push(pad_struct_array(table, max_rows)?);
        }
    }

    let out_schema = Arc::new(Schema::new_with_metadata(out_fields, metadata));
    let out_batch = RecordBatch::try_new(out_schema.clone(), out_columns)
        .context("failed to build patched root RecordBatch")?;

    let write_options = ipc_write_options_from_env()?;
    let mut output = File::create(output_path).with_context(|| {
        format!(
            "failed to create output .rpf file at {}",
            output_path.display()
        )
    })?;
    let mut writer = FileWriter::try_new_with_options(&mut output, &out_schema, write_options)
        .context("failed to initialize patched Arrow IPC FileWriter")?;
    writer.write_metadata(METADATA_KEY_BRANDING, BRANDING);
    writer.write_metadata(METADATA_KEY_VERSION, RPF_VERSION);
    writer.write_metadata(METADATA_KEY_RPF_VERSION, RPF_VERSION);
    writer
        .write(&out_batch)
        .context("failed writing patched root RPF record batch")?;
    writer
        .finish()
        .context("failed finishing patched Arrow IPC file")?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{TABLE_BUSES, TABLE_BUSES_SOLVED, TableOwnership, table_ownership};

    #[test]
    fn ownership_defaults_unknown_to_converter() {
        assert_eq!(
            table_ownership("future_enrichment_v99"),
            TableOwnership::Converter
        );
        assert_eq!(table_ownership(TABLE_BUSES), TableOwnership::Converter);
        assert_eq!(table_ownership(TABLE_BUSES_SOLVED), TableOwnership::Solver);
        assert_eq!(table_ownership(TABLE_METADATA), TableOwnership::Shared);
    }

    #[test]
    fn shared_metadata_overlays_only_non_null_patch_values() -> Result<()> {
        use arrow::array::Int32Array;
        use arrow::datatypes::{DataType, Field};
        let schema = Arc::new(Schema::new(vec![
            Field::new("solver_iterations", DataType::Int32, true),
            Field::new("pv_to_pq_switch_count", DataType::Int32, true),
        ]));
        let row = |iterations: i32, switches: Option<i32>| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![iterations])),
                    Arc::new(Int32Array::from(vec![switches])),
                ],
            )
        };
        let merged = merge_metadata_batches(&row(4, Some(2))?, &row(6, None)?)?;
        assert_eq!(merged, row(6, Some(2))?);
        Ok(())
    }
}
