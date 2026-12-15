/*
Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power
Copyright (c) 2026 Raptrix Power
*/

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Root order is flexible on read. No solved-snapshot variant is a canonical table.

mod common;

use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{
    Array, ArrayRef, Float64Array, ListArray, RecordBatch, StructArray, TimestampMicrosecondArray,
    new_null_array,
};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::ipc::{reader::FileReader, writer::FileWriter};
use raptrix_cim_arrow::{
    METADATA_KEY_FEATURE_FEASIBILITY_CERTIFICATE, METADATA_KEY_RPF_VERSION, METADATA_KEY_VERSION,
    RPF_VERSION, inspect_rpf_file, read_rpf_tables, row_count_metadata_key, rpf_file_metadata,
    table_schema,
};

fn root_batch(path: &Path) -> Result<RecordBatch> {
    let mut reader = FileReader::try_new(File::open(path)?, None)?;
    Ok(reader.next().context("root batch")??)
}

// Bypass the canonical writer in negative tests. Preserve all unmodified fields,
// logical row counts, padding and feature flags from the valid control.
fn write_ipc(path: &Path, batch: &RecordBatch, stamp: &str, alias: &str) -> Result<()> {
    let mut metadata = batch.schema().metadata().clone();
    metadata.insert(METADATA_KEY_RPF_VERSION.into(), stamp.into());
    metadata.insert(METADATA_KEY_VERSION.into(), alias.into());
    let schema = Arc::new(Schema::new_with_metadata(
        batch.schema().fields().clone(),
        metadata,
    ));
    let mut writer = FileWriter::try_new(File::create(path)?, &schema)?;
    writer.write_metadata(METADATA_KEY_RPF_VERSION, stamp);
    writer.write_metadata(METADATA_KEY_VERSION, alias);
    writer.write(&RecordBatch::try_new(schema, batch.columns().to_vec())?)?;
    writer.finish()?;
    Ok(())
}

#[test]
fn canonical_snapshot_preserves_logical_rows_and_sidecars() -> Result<()> {
    let path = common::write_snapshot("canonical_snapshot")?;
    let tables = read_rpf_tables(&path)?;
    assert_eq!(tables[18].0, "dc_converters");
    let metadata = rpf_file_metadata(&path)?;
    assert!(!metadata.contains_key("raptrix.features.dc_converters"));
    let by_name: HashMap<_, _> = tables.into_iter().collect();
    assert_eq!(by_name["dc_converters"].num_rows(), 0);
    assert_eq!(by_name["switched_shunts_solved"].num_rows(), 0);
    for (name, batch) in &by_name {
        assert_eq!(
            batch.schema().fields(),
            table_schema(name).unwrap().fields()
        );
        assert_eq!(
            metadata[&row_count_metadata_key(name)],
            batch.num_rows().to_string()
        );
    }
    for (name, flag) in [
        (
            "contingency_outcomes",
            "raptrix.features.contingency_outcomes",
        ),
        ("sal_provenance", "raptrix.features.sal_provenance"),
        ("scenario_context", "raptrix.features.scenario_context"),
        ("q_limits_solved", "raptrix.features.q_limits_solved"),
        (
            "feasibility_certificate_buses",
            METADATA_KEY_FEATURE_FEASIBILITY_CERTIFICATE,
        ),
    ] {
        assert_eq!(by_name[name].num_rows(), 1);
        assert_eq!(metadata[flag], "true");
    }
    assert!(
        by_name["contingencies"]
            .column_by_name("risk_score")
            .is_none()
    );
    let score = by_name["contingency_outcomes"]
        .column_by_name("risk_score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float64Array>()
        .unwrap();
    assert_eq!(score.value(0), 0.91);
    for (name, column) in [
        ("scenario_context", "created_timestamp_utc"),
        ("sal_provenance", "sal_enhancement_timestamp"),
    ] {
        let ts = by_name[name]
            .column_by_name(column)
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts.value(0), 1_700_000_000_123_456);
    }
    std::fs::remove_file(path)?;
    Ok(())
}

#[test]
fn read_by_root_name_but_reject_stale_or_conflicting_versions() -> Result<()> {
    let path = common::write_snapshot("snapshot_gate")?;
    let root = root_batch(&path)?;
    let reordered = root.project(&(0..root.num_columns()).rev().collect::<Vec<_>>())?;
    for stamp in ["v0.14.7", "0.14.7"] {
        write_ipc(&path, &reordered, stamp, stamp)?;
        assert_eq!(read_rpf_tables(&path)?.len(), root.num_columns());
    }
    for (stamp, alias) in [
        ("v0.14.6", "v0.14.6"),
        ("v0.15.0", "v0.15.0"),
        (RPF_VERSION, "v0.14.6"),
    ] {
        write_ipc(&path, &root, stamp, alias)?;
        assert!(
            read_rpf_tables(&path).is_err(),
            "accepted {stamp} / {alias}"
        );
    }
    let missing_dc = root.project(
        &(0..root.num_columns())
            .filter(|&i| i != 18)
            .collect::<Vec<_>>(),
    )?;
    write_ipc(&path, &missing_dc, RPF_VERSION, RPF_VERSION)?;
    assert!(format!("{:#}", read_rpf_tables(&path).unwrap_err()).contains("dc_converters"));
    std::fs::remove_file(path)?;
    Ok(())
}

fn old_empty_table(fields: &[(&str, DataType)], len: usize) -> ArrayRef {
    let fields: Fields = fields
        .iter()
        .map(|(name, ty)| Field::new(*name, ty.clone(), true))
        .collect();
    new_null_array(&DataType::Struct(fields), len)
}

fn root_table<'a>(root: &'a RecordBatch, name: &str) -> &'a StructArray {
    root.column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
}

fn project_table(root: &RecordBatch, name: &str, indices: &[usize]) -> ArrayRef {
    let original = root_table(root, name);
    let fields = indices
        .iter()
        .map(|&i| original.fields()[i].clone())
        .collect();
    let values = indices
        .iter()
        .map(|&i| original.column(i).clone())
        .collect();
    Arc::new(StructArray::new(fields, values, original.nulls().cloned()))
}

#[test]
fn restamping_does_not_make_any_retired_layout_readable() -> Result<()> {
    use DataType::{Boolean, Float64, Int32, List, Utf8};

    let path = common::write_snapshot("snapshot_layouts")?;
    let root = root_batch(&path)?;
    let len = root.num_rows();
    let definitions = root_table(&root, "contingencies");
    let outcomes = root_table(&root, "contingency_outcomes");
    let mut inline_fields = definitions.fields().to_vec();
    let mut inline_values = definitions.columns().to_vec();
    inline_fields.splice(2..2, outcomes.fields()[1..].iter().cloned());
    inline_values.splice(2..2, outcomes.columns()[1..].iter().cloned());
    let inline = StructArray::new(inline_fields.into(), inline_values, None);

    // A different list item name/nullability is a wire change even with identical data.
    let elements = definitions
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let changed_list = ListArray::new(
        Arc::new(Field::new("item", elements.value_type(), true)),
        elements.offsets().clone(),
        elements.values().clone(),
        elements.nulls().cloned(),
    );
    let mut changed_fields = definitions.fields().to_vec();
    let mut changed_values = definitions.columns().to_vec();
    changed_fields[1] = Arc::new(Field::new(
        "elements",
        changed_list.data_type().clone(),
        false,
    ));
    changed_values[1] = Arc::new(changed_list);
    let nested = StructArray::new(changed_fields.into(), changed_values, None);
    let metadata_width = root_table(&root, "metadata").num_columns();
    let variants = [
        ("contingencies", Arc::new(inline) as ArrayRef),
        ("contingencies", Arc::new(nested) as ArrayRef),
        (
            "multi_section_lines",
            old_empty_table(
                &[
                    ("line_id", Int32),
                    ("parent_line_id", Int32),
                    ("section_index", Int32),
                    ("section_branch_id", Int32),
                    ("from_bus_id", Int32),
                    ("to_bus_id", Int32),
                    ("status", Boolean),
                    ("name", Utf8),
                ],
                len,
            ),
        ),
        (
            "dc_lines_2w",
            old_empty_table(
                &[
                    ("dc_line_id", Int32),
                    ("from_bus_id", Int32),
                    ("to_bus_id", Int32),
                    ("status", Boolean),
                    ("is_vsc", Boolean),
                    ("control_mode", Utf8),
                    ("name", Utf8),
                    ("p_setpoint_mw", Float64),
                    ("p_min_mw", Float64),
                    ("p_max_mw", Float64),
                    ("loss_factor", Float64),
                ],
                len,
            ),
        ),
        (
            "switched_shunt_banks",
            old_empty_table(
                &[
                    ("bank_id", Int32),
                    ("bus_id", Int32),
                    ("status", Boolean),
                    ("v_low", Float64),
                    ("v_high", Float64),
                    ("b_steps", List(Arc::new(Field::new("item", Float64, true)))),
                    ("current_step", Int32),
                    ("name", Utf8),
                ],
                len,
            ),
        ),
        (
            "generators_solved",
            project_table(&root, "generators_solved", &[0, 1, 4, 5, 6]),
        ),
        (
            "buses_solved",
            project_table(&root, "buses_solved", &[0, 1, 2]),
        ),
        (
            "contingencies",
            project_table(&root, "contingencies", &[0, 1]),
        ),
        (
            "metadata",
            project_table(
                &root,
                "metadata",
                &(0..metadata_width - 1).collect::<Vec<_>>(),
            ),
        ),
    ];
    for (name, variant) in variants {
        let idx = root.schema().index_of(name)?;
        let mut fields = root.schema().fields().to_vec();
        let mut columns = root.columns().to_vec();
        fields[idx] = Arc::new(Field::new(name, variant.data_type().clone(), true));
        columns[idx] = variant;
        let schema = Schema::new_with_metadata(fields, root.schema().metadata().clone());
        let changed = RecordBatch::try_new(Arc::new(schema), columns)?;
        write_ipc(&path, &changed, RPF_VERSION, RPF_VERSION)?;
        let err = read_rpf_tables(&path).expect_err(name);
        assert!(format!("{err:#}").contains(name), "{name}: {err:#}");
        assert!(inspect_rpf_file(&path).is_err(), "health accepted {name}");
    }
    std::fs::remove_file(path)?;
    Ok(())
}

#[test]
fn external_solved_snapshot_when_configured() -> Result<()> {
    if let Some(path) = std::env::var_os("RAPTRIX_SOLVED_SNAPSHOT_RPF") {
        let tables: HashMap<_, _> = read_rpf_tables(std::path::PathBuf::from(path))?
            .into_iter()
            .collect();
        assert!(tables["buses_solved"].num_rows() > 0);
        assert_eq!(
            tables["generators_solved"].schema().fields(),
            raptrix_cim_arrow::generators_solved_schema().fields()
        );
    }
    Ok(())
}
