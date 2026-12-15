// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Sparse `facility_memberships` sidecar. The wire key is the plural equipment
//! table name and its trimmed mRID, or (without mRID) the decimal branch/line ID
//! or ordered transformer terminals separated by `:` followed by `:` and the
//! trimmed circuit ID. Dictionary keys and row positions are never wire IDs.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet, hash_map::Entry};
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow::array::{
    Array, ArrayRef, BooleanArray, DictionaryArray, Int32Array, ListArray, ListBuilder,
    RecordBatch, StringArray, StringBuilder, StringDictionaryBuilder,
};
use arrow::datatypes::{DataType, Int32Type};

use crate::schema::{
    TABLE_BRANCHES, TABLE_FACILITY_MEMBERSHIPS, TABLE_MULTI_SECTION_LINES, TABLE_TRANSFORMERS_2W,
    TABLE_TRANSFORMERS_3W, facility_memberships_schema,
};

/// Independent flags in wire order. A null value does not override the parent.
pub const FACILITY_MEMBERSHIP_COLUMNS: &[&str] = &["is_secured", "is_bes", "is_bps", "is_bptf"];

type Flags = [Option<bool>; 4];

/// An explicit section value (including false) wins over its parent's value.
pub fn resolve_facility_membership(row: Option<bool>, parent: Option<bool>) -> Option<bool> {
    row.or(parent)
}

/// An overlay for one equipment item. Omitted values preserve existing values;
/// `Some(vec![])` explicitly replaces tags with an empty list.
#[derive(Debug, Clone, Default)]
pub struct FacilityMembershipStamp {
    /// Plural equipment table name. Defaults to `branches` if omitted.
    pub table: String,
    pub mrid: Option<String>,
    pub branch_id: Option<i32>,
    pub line_id: Option<i32>,
    pub from_bus_id: Option<i32>,
    pub to_bus_id: Option<i32>,
    pub bus_h_id: Option<i32>,
    pub bus_m_id: Option<i32>,
    pub bus_l_id: Option<i32>,
    pub ckt: Option<String>,
    pub is_secured: Option<bool>,
    pub is_bes: Option<bool>,
    pub is_bps: Option<bool>,
    pub is_bptf: Option<bool>,
    pub tags: Option<Vec<String>>,
}

fn kind(name: &str) -> Result<&'static str> {
    match name.trim() {
        TABLE_BRANCHES => Ok(TABLE_BRANCHES),
        TABLE_MULTI_SECTION_LINES => Ok(TABLE_MULTI_SECTION_LINES),
        TABLE_TRANSFORMERS_2W => Ok(TABLE_TRANSFORMERS_2W),
        TABLE_TRANSFORMERS_3W => Ok(TABLE_TRANSFORMERS_3W),
        _ => bail!("invalid facility_memberships equipment_kind '{name}'"),
    }
}

fn nonblank(value: &str) -> Option<&str> {
    let value = value.trim();
    (!value.is_empty()).then_some(value)
}

fn transformer_id(first: i32, second: i32, third: Option<i32>, ckt: &str) -> String {
    let ckt = ckt.trim();
    match third {
        Some(third) => format!("{first}:{second}:{third}:{ckt}"),
        None => format!("{first}:{second}:{ckt}"),
    }
}

impl FacilityMembershipStamp {
    fn kind(&self) -> Result<&'static str> {
        if self.table.is_empty() {
            Ok(TABLE_BRANCHES)
        } else {
            kind(&self.table)
        }
    }

    fn fallback(&self, table: &str) -> Option<String> {
        Some(match table {
            TABLE_BRANCHES => self.branch_id?.to_string(),
            TABLE_MULTI_SECTION_LINES => self.line_id?.to_string(),
            TABLE_TRANSFORMERS_2W => transformer_id(
                self.from_bus_id?,
                self.to_bus_id?,
                None,
                self.ckt.as_deref()?,
            ),
            TABLE_TRANSFORMERS_3W => transformer_id(
                self.bus_h_id?,
                self.bus_m_id?,
                Some(self.bus_l_id?),
                self.ckt.as_deref()?,
            ),
            _ => return None,
        })
    }
}

fn column<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref())
        .with_context(|| format!("missing or invalid facility membership column '{name}'"))
}

fn dict_at(dict: &DictionaryArray<Int32Type>, row: usize) -> Result<&str> {
    let values = dict
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .context("expected Utf8 dictionary values")?;
    let key = dict.key(row).context("null dictionary key")?;
    ensure!(
        key < values.len() && values.is_valid(key),
        "invalid dictionary value at row {row}"
    );
    Ok(values.value(key))
}

fn fallback_ids<'a>(
    batch: &'a RecordBatch,
    table: &str,
) -> Result<impl Fn(usize) -> Result<String> + 'a> {
    let (first, second, third) = match table {
        TABLE_BRANCHES => ("branch_id", None, None),
        TABLE_MULTI_SECTION_LINES => ("line_id", None, None),
        TABLE_TRANSFORMERS_2W => ("from_bus_id", Some("to_bus_id"), None),
        TABLE_TRANSFORMERS_3W => ("bus_h_id", Some("bus_m_id"), Some("bus_l_id")),
        _ => bail!("unsupported facility membership table '{table}'"),
    };
    let ints = |name| column::<Int32Array>(batch, name);
    let first = ints(first)?;
    let second = second.map(ints).transpose()?;
    let third = third.map(ints).transpose()?;
    let ckt = second
        .map(|_| column::<DictionaryArray<Int32Type>>(batch, "ckt"))
        .transpose()?;
    Ok(move |row| {
        let at = |col: &Int32Array| {
            ensure!(col.is_valid(row), "null equipment identifier at row {row}");
            Ok(col.value(row))
        };
        let first = at(first)?;
        match (second, ckt) {
            (Some(second), Some(ckt)) => Ok(transformer_id(
                first,
                at(second)?,
                third.map(at).transpose()?,
                dict_at(ckt, row)?,
            )),
            _ => Ok(first.to_string()),
        }
    })
}

/// Built once per referenced kind. A fallback stamp may identify an mRID-bearing
/// row, but only the canonical mRID is ever written for that row.
struct Targets<'a> {
    canonical: HashMap<Cow<'a, str>, usize>,
    mrids: Option<&'a StringArray>,
    by_fallback: HashMap<String, Option<usize>>,
}

impl<'a> Targets<'a> {
    fn new(batch: &'a RecordBatch, table: &str, authoring: bool) -> Result<Self> {
        let mut targets = Self {
            canonical: HashMap::with_capacity(batch.num_rows()),
            mrids: batch
                .column_by_name("mrid")
                .map(|_| column(batch, "mrid"))
                .transpose()?,
            by_fallback: HashMap::new(),
        };
        let fallback = fallback_ids(batch, table)?;
        for row in 0..batch.num_rows() {
            let id = match targets.mrid(row) {
                Some(mrid) => {
                    if authoring {
                        // Distinct mRIDs can share terminals. Only a lookup by
                        // those terminals is ambiguous in that case.
                        targets
                            .by_fallback
                            .entry(fallback(row)?)
                            .and_modify(|r| *r = None)
                            .or_insert(Some(row));
                    }
                    Cow::Borrowed(mrid)
                }
                None => Cow::Owned(fallback(row)?),
            };
            match targets.canonical.entry(id) {
                Entry::Vacant(slot) => {
                    slot.insert(row);
                }
                Entry::Occupied(slot) => bail!("ambiguous {table} equipment_id '{}'", slot.key()),
            }
        }
        Ok(targets)
    }

    fn mrid(&self, row: usize) -> Option<&'a str> {
        self.mrids
            .filter(|m| m.is_valid(row))
            .and_then(|m| nonblank(m.value(row)))
    }

    fn wire_target(&self, table: &str, id: &str) -> Result<(&str, usize)> {
        if let Some((id, &row)) = self.canonical.get_key_value(id) {
            return Ok((id, row));
        }
        // Circuit padding can occur *after* the last bus separator. Do not
        // normalize internal whitespace in mRIDs or in the circuit itself.
        let terminals = match table {
            TABLE_TRANSFORMERS_2W => 2,
            TABLE_TRANSFORMERS_3W => 3,
            _ => 0,
        };
        if terminals > 0
            && let Some((end, _)) = id.match_indices(':').nth(terminals - 1)
        {
            let (prefix, ckt) = id.split_at(end + 1);
            let normalized = format!("{prefix}{}", ckt.trim());
            if let Some((key, &row)) = self.canonical.get_key_value(normalized.as_str())
                && self.mrid(row).is_none()
            {
                return Ok((key, row));
            }
        }
        bail!("dangling facility_memberships {table} equipment_id '{id}'")
    }

    fn stamp_target(
        &self,
        table: &str,
        stamp: &FacilityMembershipStamp,
    ) -> Result<(usize, String)> {
        if let Some(mrid) = stamp.mrid.as_deref().and_then(nonblank) {
            let row = self
                .canonical
                .get(mrid)
                .filter(|&&row| self.mrid(row).is_some())
                .with_context(|| format!("unknown {table} mrid '{mrid}'"))?;
            return Ok((*row, mrid.to_owned()));
        }
        let id = stamp
            .fallback(table)
            .with_context(|| format!("missing stable identity for {table} stamp"))?;
        let direct = self
            .canonical
            .get(id.as_str())
            .copied()
            .filter(|&row| self.mrid(row).is_none());
        match (direct, self.by_fallback.get(&id)) {
            (Some(row), None) => Ok((row, id)),
            (None, Some(Some(row))) => Ok((
                *row,
                self.mrid(*row).context("missing target mrid")?.to_owned(),
            )),
            (None, None) => bail!("unknown {table} equipment_id '{id}'"),
            _ => bail!("ambiguous {table} stamp '{id}'"),
        }
    }
}

#[derive(Debug)]
struct Membership<'a> {
    table: &'static str,
    id: String,
    has_mrid: bool,
    target_row: usize,
    flags: Flags,
    tags: Option<Vec<&'a str>>,
}

fn join<'a>(
    batch: Option<&'a RecordBatch>,
    tables: &HashMap<&str, &RecordBatch>,
    stamps: &'a [FacilityMembershipStamp],
) -> Result<Vec<Membership<'a>>> {
    let existing = batch.map_or(0, RecordBatch::num_rows);
    let mut rows = Vec::with_capacity(existing.max(stamps.len()));
    let mut positions = HashMap::with_capacity(existing);
    let mut indexes = HashMap::new();
    let mut fallback_tables = HashSet::new();
    for stamp in stamps {
        if stamp.mrid.as_deref().and_then(nonblank).is_none() {
            fallback_tables.insert(stamp.kind()?);
        }
    }
    let targets = |table| {
        let equipment = tables
            .get(table)
            .with_context(|| format!("missing facility_memberships target table '{table}'"))?;
        Targets::new(equipment, table, fallback_tables.contains(table))
    };
    if let Some(batch) = batch {
        ensure!(
            batch.schema().fields() == facility_memberships_schema().fields(),
            "invalid facility_memberships schema"
        );
        let kinds = column::<DictionaryArray<Int32Type>>(batch, "equipment_kind")?;
        let ids = column::<StringArray>(batch, "equipment_id")?;
        let mrids = column::<StringArray>(batch, "mrid")?;
        let flags = FACILITY_MEMBERSHIP_COLUMNS
            .iter()
            .map(|name| column::<BooleanArray>(batch, name))
            .collect::<Result<Vec<_>>>()?;
        let lists = column::<ListArray>(batch, "tags")?;
        let tags = lists
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .context("expected List<Utf8> tags")?;
        for row in 0..batch.num_rows() {
            let table = kind(dict_at(kinds, row)?)?;
            if let Entry::Vacant(slot) = indexes.entry(table) {
                slot.insert(targets(table)?);
            }
            let index = &indexes[table];
            ensure!(ids.is_valid(row), "null facility_memberships equipment_id");
            let id = nonblank(ids.value(row)).context("blank facility_memberships equipment_id")?;
            let (id, target_row) = index.wire_target(table, id)?;
            let mrid = mrids
                .is_valid(row)
                .then(|| mrids.value(row))
                .and_then(nonblank);
            if mrid.is_some() {
                ensure!(
                    mrid == index.mrid(target_row),
                    "mismatched facility_memberships mrid for {table} '{id}'"
                );
            }
            ensure!(
                positions.insert((table, target_row), rows.len()).is_none(),
                "duplicate facility_memberships key {table} '{id}'"
            );
            let tags = if lists.is_valid(row) {
                let offsets = lists.value_offsets();
                Some(
                    (offsets[row] as usize..offsets[row + 1] as usize)
                        .map(|i| {
                            ensure!(
                                tags.is_valid(i),
                                "null tag at facility_memberships row {row}"
                            );
                            Ok(tags.value(i))
                        })
                        .collect::<Result<_>>()?,
                )
            } else {
                None
            };
            rows.push(Membership {
                table,
                id: id.to_owned(),
                has_mrid: mrid.is_some(),
                target_row,
                flags: std::array::from_fn(|i| flags[i].is_valid(row).then(|| flags[i].value(row))),
                tags,
            });
        }
    }

    let mut stamped = HashSet::with_capacity(stamps.len());
    for stamp in stamps {
        let table = stamp.kind()?;
        if let Entry::Vacant(slot) = indexes.entry(table) {
            slot.insert(targets(table)?);
        }
        let index = &indexes[table];
        let (target_row, id) = index.stamp_target(table, stamp)?;
        let key = (table, target_row);
        ensure!(
            stamped.insert(key),
            "duplicate facility_membership stamp for {table} '{id}'"
        );
        // New stamps cannot collide with one another (`stamped` above).
        // Only existing sidecar entries require a lookup by position.
        let position = positions.get(&key).copied().unwrap_or_else(|| {
            rows.push(Membership {
                table,
                id,
                has_mrid: index.mrid(target_row).is_some(),
                target_row,
                flags: [None; 4],
                tags: None,
            });
            rows.len() - 1
        });
        let row = &mut rows[position];
        let overrides = [stamp.is_secured, stamp.is_bes, stamp.is_bps, stamp.is_bptf];
        for (value, update) in row.flags.iter_mut().zip(overrides) {
            *value = update.or(*value);
        }
        if let Some(tags) = &stamp.tags {
            row.tags = Some(tags.iter().map(String::as_str).collect());
        }
    }
    Ok(rows)
}

/// Validate canonical sidecar keys, uniqueness and equipment foreign keys.
pub fn validate_facility_memberships(
    batch: &RecordBatch,
    tables: &HashMap<&str, &RecordBatch>,
) -> Result<()> {
    join(Some(batch), tables, &[])?;
    Ok(())
}

/// Merge stamps with `tables["facility_memberships"]` (if present), returning
/// only the sparse sidecar. Existing rows retain their order, followed by new
/// stamps in input order. Inherited values are never materialized.
pub fn apply_facility_membership_stamps(
    tables: &HashMap<&str, &RecordBatch>,
    stamps: &[FacilityMembershipStamp],
) -> Result<RecordBatch> {
    let rows = join(
        tables.get(TABLE_FACILITY_MEMBERSHIPS).copied(),
        tables,
        stamps,
    )?;
    let schema = Arc::new(facility_memberships_schema());
    let DataType::List(item) = schema.field_with_name("tags")?.data_type() else {
        bail!("expected List<Utf8> tags");
    };
    let mut kinds = StringDictionaryBuilder::<Int32Type>::new();
    let mut tags = ListBuilder::new(StringBuilder::new()).with_field(item.clone());
    for row in &rows {
        kinds.append(row.table)?;
        if let Some(values) = &row.tags {
            for tag in values {
                tags.values().append_value(tag);
            }
        }
        tags.append(row.tags.is_some());
    }
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(kinds.finish()),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.id.as_str()),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter()
                .map(|row| row.has_mrid.then_some(row.id.as_str())),
        )),
    ];
    for i in 0..FACILITY_MEMBERSHIP_COLUMNS.len() {
        columns.push(Arc::new(BooleanArray::from_iter(
            rows.iter().map(|row| row.flags[i]),
        )));
    }
    columns.push(Arc::new(tags.finish()));
    Ok(RecordBatch::try_new(schema, columns)?)
}

/// Resolve section flags in branch row order for consumption, never for export.
pub fn resolve_branch_memberships(
    tables: &HashMap<&str, &RecordBatch>,
) -> Result<Vec<[Option<bool>; 4]>> {
    let branches = tables.get(TABLE_BRANCHES).context("missing branches")?;
    let mut resolved = vec![[None; 4]; branches.num_rows()];
    let Some(batch) = tables.get(TABLE_FACILITY_MEMBERSHIPS) else {
        return Ok(resolved);
    };
    let mut parents = HashMap::new();
    for row in join(Some(batch), tables, &[])? {
        match row.table {
            TABLE_BRANCHES => resolved[row.target_row] = row.flags,
            TABLE_MULTI_SECTION_LINES => {
                parents.insert(row.id.parse::<i32>()?, row.flags);
            }
            _ => {}
        }
    }
    if !parents.is_empty() {
        let line_ids = column::<Int32Array>(branches, "parent_line_id")?;
        for (section, line) in resolved.iter_mut().zip(line_ids) {
            if let Some(parent) = line.and_then(|id| parents.get(&id)) {
                for (value, inherited) in section.iter_mut().zip(parent) {
                    *value = resolve_facility_membership(*value, *inherited);
                }
            }
        }
    }
    Ok(resolved)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn branches(ids: &[i32], mrids: &[Option<&str>]) -> RecordBatch {
        RecordBatch::try_from_iter([
            (
                "branch_id",
                Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef,
            ),
            ("mrid", Arc::new(StringArray::from(mrids.to_vec()))),
            (
                "parent_line_id",
                Arc::new(Int32Array::from(vec![10; ids.len()])),
            ),
        ])
        .unwrap()
    }

    fn branch(id: i32) -> FacilityMembershipStamp {
        FacilityMembershipStamp {
            branch_id: Some(id),
            is_secured: Some(false),
            ..Default::default()
        }
    }

    fn dict(values: &[&str]) -> ArrayRef {
        Arc::new(DictionaryArray::<Int32Type>::from_iter(
            values.iter().copied(),
        ))
    }

    fn replace(batch: &RecordBatch, name: &str, data: ArrayRef) -> RecordBatch {
        let mut columns = batch.columns().to_vec();
        columns[batch.schema().index_of(name).unwrap()] = data;
        RecordBatch::try_new(batch.schema(), columns).unwrap()
    }

    #[test]
    fn sparse_overlay_and_per_flag_inheritance() -> Result<()> {
        let equipment = branches(&[20, 10, 30], &[Some(" A 01 "), None, Some("  ")]);
        let lines = RecordBatch::try_from_iter([(
            "line_id",
            Arc::new(Int32Array::from(vec![10])) as ArrayRef,
        )])?;
        let mut tables = HashMap::from([
            (TABLE_BRANCHES, &equipment),
            (TABLE_MULTI_SECTION_LINES, &lines),
        ]);
        let sidecar = apply_facility_membership_stamps(
            &tables,
            &[
                FacilityMembershipStamp {
                    table: TABLE_MULTI_SECTION_LINES.into(),
                    line_id: Some(10),
                    is_secured: Some(true),
                    is_bes: Some(false),
                    tags: Some(vec!["tag 1".into(), "A".into()]),
                    ..Default::default()
                },
                FacilityMembershipStamp {
                    mrid: Some("A 01".into()),
                    tags: Some(vec![]),
                    ..branch(10)
                },
                branch(10),
            ],
        )?;
        validate_facility_memberships(&sidecar, &tables)?;
        assert_eq!(sidecar.num_rows(), 3);
        assert!(equipment.column_by_name("is_secured").is_none());
        assert_eq!(
            column::<StringArray>(&sidecar, "equipment_id")?.value(1),
            "A 01"
        );
        assert_eq!(column::<StringArray>(&sidecar, "mrid")?.value(1), "A 01");
        tables.insert(TABLE_FACILITY_MEMBERSHIPS, &sidecar);
        let patched = apply_facility_membership_stamps(
            &tables,
            &[FacilityMembershipStamp {
                is_secured: None,
                is_bps: Some(true),
                ..branch(20)
            }],
        )?;
        assert_eq!(
            sidecar.column_by_name("tags"),
            patched.column_by_name("tags")
        );
        let tags = column::<ListArray>(&patched, "tags")?;
        assert_eq!(
            tags.value(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap(),
            &StringArray::from(vec!["tag 1", "A"])
        );
        assert!(tags.is_valid(1) && tags.value_length(1) == 0);
        assert!(tags.is_null(2));
        assert!(column::<BooleanArray>(&patched, "is_bes")?.is_null(1));
        tables.insert(TABLE_FACILITY_MEMBERSHIPS, &patched);
        assert_eq!(
            resolve_branch_memberships(&tables)?,
            vec![
                [Some(false), Some(false), Some(true), None],
                [Some(false), Some(false), None, None],
                [Some(true), Some(false), None, None],
            ]
        );
        Ok(())
    }

    #[test]
    fn ordered_transformer_keys_preserve_circuit_spelling() -> Result<()> {
        let ints = |v| Arc::new(Int32Array::from(vec![v; 2])) as ArrayRef;
        let two = RecordBatch::try_from_iter([
            ("from_bus_id", ints(5)),
            ("to_bus_id", ints(2)),
            ("ckt", dict(&[" 01 ", "1"])),
            ("mrid", Arc::new(StringArray::from(vec![None, Some(" ")]))),
        ])?;
        let three = RecordBatch::try_from_iter([
            ("bus_h_id", ints(5)),
            ("bus_m_id", ints(2)),
            ("bus_l_id", ints(6)),
            ("ckt", dict(&["A 1", "a 1"])),
        ])?;
        let tables = HashMap::from([
            (TABLE_TRANSFORMERS_2W, &two),
            (TABLE_TRANSFORMERS_3W, &three),
        ]);
        let two_stamp = |from, to, ckt: &str| FacilityMembershipStamp {
            table: TABLE_TRANSFORMERS_2W.into(),
            from_bus_id: Some(from),
            to_bus_id: Some(to),
            ckt: Some(ckt.into()),
            is_secured: Some(true),
            ..Default::default()
        };
        let three_stamp = |m, l| FacilityMembershipStamp {
            table: TABLE_TRANSFORMERS_3W.into(),
            bus_h_id: Some(5),
            bus_m_id: Some(m),
            bus_l_id: Some(l),
            ckt: Some(" a 1 ".into()),
            is_bptf: Some(true),
            ..Default::default()
        };
        let batch = apply_facility_membership_stamps(
            &tables,
            &[
                two_stamp(5, 2, "01"),
                two_stamp(5, 2, " 1 "),
                three_stamp(2, 6),
            ],
        )?;
        assert_eq!(
            column::<StringArray>(&batch, "equipment_id")?,
            &StringArray::from(vec!["5:2:01", "5:2:1", "5:2:6:a 1"])
        );
        assert_eq!(column::<StringArray>(&batch, "mrid")?.null_count(), 3);
        validate_facility_memberships(&batch, &tables)?;
        let duplicate = replace(
            &batch,
            "equipment_id",
            Arc::new(StringArray::from(vec!["5:2:01", " 5:2: 01 ", "5:2:6:a 1"])),
        );
        assert!(
            validate_facility_memberships(&duplicate, &tables)
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );
        for stamp in [two_stamp(2, 5, "01"), three_stamp(6, 2)] {
            assert!(apply_facility_membership_stamps(&tables, &[stamp]).is_err());
        }
        let collided = replace(&two, "ckt", dict(&["01", " 01 "]));
        assert!(
            apply_facility_membership_stamps(
                &HashMap::from([(TABLE_TRANSFORMERS_2W, &collided)]),
                &[two_stamp(5, 2, "01")]
            )
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn rejects_duplicate_ambiguous_invalid_and_dangling_keys() -> Result<()> {
        let equipment = branches(&[4, 7], &[Some(" A "), None]);
        let tables = HashMap::from([(TABLE_BRANCHES, &equipment)]);
        let by_mrid = FacilityMembershipStamp {
            mrid: Some(" A".into()),
            ..branch(7)
        };
        assert!(apply_facility_membership_stamps(&tables, &[branch(4), by_mrid]).is_err());
        for stamp in [
            branch(0),
            FacilityMembershipStamp::default(),
            FacilityMembershipStamp {
                table: "branch".into(),
                ..branch(7)
            },
            FacilityMembershipStamp {
                mrid: Some("7".into()),
                ..branch(7)
            },
        ] {
            assert!(apply_facility_membership_stamps(&tables, &[stamp]).is_err());
        }
        let batch = apply_facility_membership_stamps(&tables, &[branch(4), branch(7)])?;
        for invalid in [
            replace(&batch, "equipment_kind", dict(&["branches", "loads"])),
            replace(
                &batch,
                "equipment_id",
                Arc::new(StringArray::from(vec!["A", " A "])),
            ),
            replace(
                &batch,
                "equipment_id",
                Arc::new(StringArray::from(vec!["4", "7"])),
            ),
            replace(
                &batch,
                "equipment_id",
                Arc::new(StringArray::from(vec!["A", " "])),
            ),
            replace(
                &batch,
                "mrid",
                Arc::new(StringArray::from(vec!["A", "other"])),
            ),
        ] {
            assert!(validate_facility_memberships(&invalid, &tables).is_err());
        }
        for collided in [
            branches(&[4, 7], &[Some(" A "), Some("A")]),
            branches(&[4, 7], &[Some(" 7 "), None]),
            branches(&[7, 7], &[None, None]),
        ] {
            let targets = HashMap::from([(TABLE_BRANCHES, &collided)]);
            assert!(
                validate_facility_memberships(&batch, &targets)
                    .unwrap_err()
                    .to_string()
                    .contains("ambiguous")
            );
        }
        Ok(())
    }
}
