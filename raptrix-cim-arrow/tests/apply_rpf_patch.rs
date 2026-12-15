/*
Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power
Copyright (c) 2026 Raptrix Power
*/

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Lossless patch re-export: converter-owned tables survive solve patches.

use std::collections::HashMap;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result};
use arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, Int32Array, StringArray, StringDictionaryBuilder,
    StructArray, new_null_array,
};
use arrow::datatypes::{DataType, Field, Int32Type, Schema};
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::FileWriter;
use arrow::record_batch::RecordBatch;

use raptrix_cim_arrow::{
    BRANDING, ContingencyElementRow, ContingencyRow, METADATA_KEY_BRANDING, METADATA_KEY_CASE_MODE,
    METADATA_KEY_FEATURE_CONTINGENCY_OUTCOMES, METADATA_KEY_FEATURE_SAL_PROVENANCE,
    METADATA_KEY_RPF_VERSION, METADATA_KEY_SOLVED_STATE_PRESENCE, METADATA_KEY_VERSION,
    RPF_VERSION, RootWriteOptions, TABLE_BRANCHES, TABLE_BUSES, TABLE_BUSES_SOLVED,
    TABLE_CONTINGENCIES, TABLE_CONTINGENCY_OUTCOMES, TABLE_DC_CONVERTERS, TABLE_DIAGRAM_OBJECTS,
    TABLE_DIAGRAM_POINTS, TABLE_SAL_PROVENANCE, all_table_schemas, apply_rpf_patch,
    build_contingencies_batch_full, buses_schema, buses_solved_schema, contingency_outcomes_schema,
    diagram_objects_schema, diagram_points_schema, read_rpf_tables, row_count_metadata_key,
    rpf_file_metadata, sal_provenance_schema, solved_state_table_schemas, write_root_rpf,
    write_root_rpf_with_metadata,
};

fn paths(test: &str) -> Result<(PathBuf, PathBuf, PathBuf)> {
    let tmp = std::env::temp_dir().join(format!("raptrix_patch_{}_{test}", std::process::id()));
    std::fs::create_dir_all(&tmp)?;
    Ok((
        tmp.join("source.rpf"),
        tmp.join("patch.rpf"),
        tmp.join("out.rpf"),
    ))
}

fn empty_canonical_batches() -> HashMap<&'static str, RecordBatch> {
    all_table_schemas()
        .into_iter()
        .map(|(name, schema)| (name, RecordBatch::new_empty(Arc::new(schema))))
        .collect()
}

fn one_bus_batch(lat: Option<f64>, lon: Option<f64>) -> Result<RecordBatch> {
    let mut name = StringDictionaryBuilder::<Int32Type>::new();
    name.append("NORTH")?;
    let mut bus_type = StringDictionaryBuilder::<Int32Type>::new();
    bus_type.append("PQ")?;
    let mut uuid = StringDictionaryBuilder::<Int32Type>::new();
    uuid.append("bus-uuid-1")?;

    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![1])),
        Arc::new(name.finish()),
        Arc::new(bus_type.finish()),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![1.0])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![-9999.0])),
        Arc::new(Float64Array::from(vec![9999.0])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Int32Array::from(vec![1])),
        Arc::new(Int32Array::from(vec![1])),
        Arc::new(Int32Array::from(vec![Some(1)])),
        Arc::new(Float64Array::from(vec![0.9])),
        Arc::new(Float64Array::from(vec![1.1])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![230.0])),
        Arc::new(uuid.finish()),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![0.0])),
        Arc::new(Float64Array::from(vec![lat])),
        Arc::new(Float64Array::from(vec![lon])),
    ];
    Ok(RecordBatch::try_new(Arc::new(buses_schema()), columns)?)
}

fn diagram_batches() -> Result<(RecordBatch, RecordBatch)> {
    let objects = RecordBatch::try_new(
        Arc::new(diagram_objects_schema()),
        vec![
            Arc::new(StringArray::from(vec!["bus:1"])) as _,
            Arc::new(StringArray::from(vec!["bus"])) as _,
            Arc::new(StringArray::from(vec!["overview"])) as _,
            Arc::new(Float32Array::from(vec![Some(15.0)])) as _,
            Arc::new(arrow::array::BooleanArray::from(vec![true])) as _,
            Arc::new(Int32Array::from(vec![Some(2)])) as _,
        ],
    )?;
    let points = RecordBatch::try_new(
        Arc::new(diagram_points_schema()),
        vec![
            Arc::new(StringArray::from(vec!["bus:1"])) as _,
            Arc::new(StringArray::from(vec!["overview"])) as _,
            Arc::new(Int32Array::from(vec![0])) as _,
            Arc::new(Float64Array::from(vec![10.0])) as _,
            Arc::new(Float64Array::from(vec![30.0])) as _,
        ],
    )?;
    Ok((objects, points))
}

fn one_row(schema: Schema, values: &[(&str, ArrayRef)]) -> Result<RecordBatch> {
    let columns = schema
        .fields()
        .iter()
        .map(|field| {
            values
                .iter()
                .find(|(name, _)| *name == field.name())
                .map(|(_, value)| value.clone())
                .unwrap_or_else(|| new_null_array(field.data_type(), 1))
        })
        .collect();
    Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
}

fn dictionary(value: &str) -> Result<ArrayRef> {
    let mut builder = StringDictionaryBuilder::<Int32Type>::new();
    builder.append(value)?;
    Ok(Arc::new(builder.finish()))
}

fn add_state(
    batches: &mut HashMap<&'static str, RecordBatch>,
    presence: &str,
) -> Result<HashMap<String, String>> {
    for (name, schema) in solved_state_table_schemas() {
        batches.insert(name, RecordBatch::new_empty(Arc::new(schema)));
    }
    batches.insert(
        TABLE_BUSES_SOLVED,
        one_row(
            buses_solved_schema(),
            &[
                ("bus_id", Arc::new(Int32Array::from(vec![1]))),
                ("v_mag_pu", Arc::new(Float64Array::from(vec![1.02]))),
                ("provenance", dictionary(presence)?),
            ],
        )?,
    );
    let mode = if presence == "seed_only" {
        "warm_start_planning"
    } else {
        "solved_snapshot"
    };
    Ok(HashMap::from([
        (METADATA_KEY_CASE_MODE.into(), mode.into()),
        (METADATA_KEY_SOLVED_STATE_PRESENCE.into(), presence.into()),
    ]))
}

#[test]
fn patch_preserves_converter_gis_and_diagram_takes_solved_from_patch() -> Result<()> {
    let (source_path, patch_path, output_path) = paths("gis")?;

    let (objects, points) = diagram_batches()?;
    let mut source_batches = empty_canonical_batches();
    source_batches.insert(TABLE_BUSES, one_bus_batch(Some(32.85), Some(-97.75))?);
    source_batches.insert(TABLE_DIAGRAM_OBJECTS, objects);
    source_batches.insert(TABLE_DIAGRAM_POINTS, points);
    write_root_rpf(
        &source_path,
        &source_batches,
        &RootWriteOptions {
            include_diagram_layout: true,
            ..Default::default()
        },
    )?;

    // Simulate a core full rebuild: GIS wiped, no diagram, but solved table present.
    let mut patch_batches = empty_canonical_batches();
    patch_batches.insert(TABLE_BUSES, one_bus_batch(None, None)?);
    let metadata = add_state(&mut patch_batches, "actual_solved")?;
    write_root_rpf_with_metadata(
        &patch_path,
        &patch_batches,
        &RootWriteOptions {
            include_solved_state: true,
            ..Default::default()
        },
        &metadata,
    )?;

    apply_rpf_patch(&source_path, &patch_path, &output_path)?;

    let tables = read_rpf_tables(&output_path)?;
    let buses = tables
        .iter()
        .find(|(name, _)| name == TABLE_BUSES)
        .map(|(_, batch)| batch)
        .context("buses missing")?;
    let lat = buses
        .column_by_name("latitude")
        .context("latitude missing")?
        .as_any()
        .downcast_ref::<Float64Array>()
        .context("latitude type")?;
    let lon = buses
        .column_by_name("longitude")
        .context("longitude missing")?
        .as_any()
        .downcast_ref::<Float64Array>()
        .context("longitude type")?;
    assert!(
        (lat.value(0) - 32.85).abs() < 1e-9,
        "GIS latitude must come from source"
    );
    assert!(
        (lon.value(0) - (-97.75)).abs() < 1e-9,
        "GIS longitude must come from source"
    );

    let diagram_objects = tables
        .iter()
        .find(|(name, _)| name == TABLE_DIAGRAM_OBJECTS)
        .map(|(_, batch)| batch)
        .context("diagram_objects must passthrough from source")?;
    assert_eq!(diagram_objects.num_rows(), 1);

    let buses_solved = tables
        .iter()
        .find(|(name, _)| name == TABLE_BUSES_SOLVED)
        .map(|(_, batch)| batch)
        .context("buses_solved must come from patch")?;
    assert_eq!(buses_solved.num_rows(), 1);

    Ok(())
}

#[test]
fn empty_solver_patch_is_lossless_for_converter_tables() -> Result<()> {
    let (source_path, patch_path, output_path) = paths("empty")?;

    let (objects, points) = diagram_batches()?;
    let mut source_batches = empty_canonical_batches();
    source_batches.insert(TABLE_BUSES, one_bus_batch(Some(53.23), Some(-4.35))?);
    source_batches.insert(TABLE_DIAGRAM_OBJECTS, objects.clone());
    source_batches.insert(TABLE_DIAGRAM_POINTS, points.clone());
    source_batches.insert(
        TABLE_SAL_PROVENANCE,
        one_row(
            sal_provenance_schema(),
            &[(
                "baseline_source_case_id",
                Arc::new(StringArray::from(vec!["original"])),
            )],
        )?,
    );
    write_root_rpf(
        &source_path,
        &source_batches,
        &RootWriteOptions {
            include_diagram_layout: true,
            include_sal_provenance: true,
            contingencies_are_stub: true,
            ..Default::default()
        },
    )?;

    // Patch is a structural rebuild with GIS wiped — still must not win for converter tables.
    let mut patch_batches = empty_canonical_batches();
    patch_batches.insert(TABLE_BUSES, one_bus_batch(None, None)?);
    write_root_rpf(&patch_path, &patch_batches, &RootWriteOptions::default())?;

    apply_rpf_patch(&source_path, &patch_path, &output_path)?;

    let source_tables: HashMap<_, _> = read_rpf_tables(&source_path)?.into_iter().collect();
    let out_tables: HashMap<_, _> = read_rpf_tables(&output_path)?.into_iter().collect();

    let meta = rpf_file_metadata(&output_path)?;
    assert_eq!(meta[METADATA_KEY_FEATURE_SAL_PROVENANCE], "true");
    assert_eq!(meta["raptrix.features.contingencies_stub"], "true");
    for name in [
        TABLE_BUSES,
        TABLE_DIAGRAM_OBJECTS,
        TABLE_DIAGRAM_POINTS,
        TABLE_SAL_PROVENANCE,
    ] {
        let source_batch = source_tables.get(name).context(name)?;
        let out_batch = out_tables.get(name).context(name)?;
        assert_eq!(
            source_batch.num_rows(),
            out_batch.num_rows(),
            "{name} row count changed"
        );
        assert_eq!(
            source_batch.num_columns(),
            out_batch.num_columns(),
            "{name} column count changed"
        );
        for col in 0..source_batch.num_columns() {
            assert_eq!(
                source_batch.column(col).as_ref(),
                out_batch.column(col).as_ref(),
                "{name} column {col} diverged after empty-ish patch"
            );
        }
    }

    Ok(())
}

// Edit physical IPC fixtures to exercise inputs that the canonical writer
// would normalize (empty sidecars) or reject (wrong types and stamps).
fn rewrite_root(
    path: &Path,
    edit: impl FnOnce(&mut HashMap<String, String>, &mut Vec<Field>, &mut Vec<ArrayRef>),
) -> Result<()> {
    let file = File::open(path)?;
    let mut reader = FileReader::try_new(file, None)?;
    let schema = reader.schema();
    let batch = reader.next().context("source batch")??;
    drop(reader);
    let mut meta = schema.metadata().clone();
    let mut fields: Vec<Field> = schema
        .fields()
        .iter()
        .map(|field| field.as_ref().clone())
        .collect();
    let mut columns = batch.columns().to_vec();
    edit(&mut meta, &mut fields, &mut columns);
    let stamped = Arc::new(Schema::new_with_metadata(fields, meta));
    let batch = RecordBatch::try_new(stamped.clone(), columns)?;
    let mut out = File::create(path)?;
    let mut writer = FileWriter::try_new(&mut out, &stamped)?;
    writer.write(&batch)?;
    writer.finish()?;
    Ok(())
}

#[test]
fn canonicalizes_both_stamps_and_order_without_losing_unknown_extensions() -> Result<()> {
    let (source, patch, output) = paths("canonical")?;
    let mut batches = empty_canonical_batches();
    batches.insert(TABLE_BUSES, one_bus_batch(None, None)?);
    for (path, value) in [(&source, 42), (&patch, 99)] {
        write_root_rpf(path, &batches, &RootWriteOptions::default())?;
        rewrite_root(path, |meta, fields, columns| {
            meta.insert(METADATA_KEY_VERSION.into(), "0.14.7".into());
            meta.insert(METADATA_KEY_RPF_VERSION.into(), "0.14.7".into());
            meta.insert(METADATA_KEY_BRANDING.into(), "noncanonical".into());
            meta.insert("raptrix.features.dc_converters".into(), "true".into());
            meta.insert("raptrix.features.future_telemetry".into(), "true".into());
            meta.insert("rpf.rows.future_telemetry".into(), "1".into());
            let array = StructArray::new(
                vec![Field::new("sample", DataType::Int32, false)].into(),
                vec![Arc::new(Int32Array::from(vec![value]))],
                None,
            );
            fields.insert(
                0,
                Field::new("future_telemetry", array.data_type().clone(), true),
            );
            columns.insert(0, Arc::new(array));
            fields.swap(1, 2);
            columns.swap(1, 2);
        })?;
    }
    apply_rpf_patch(&source, &patch, &output)?;
    let mut reader = FileReader::try_new(File::open(&output)?, None)?;
    let schema = reader.schema();
    for meta in [schema.metadata(), reader.custom_metadata()] {
        assert_eq!(meta[METADATA_KEY_VERSION], RPF_VERSION);
        assert_eq!(meta[METADATA_KEY_RPF_VERSION], RPF_VERSION);
        assert_eq!(meta[METADATA_KEY_BRANDING], BRANDING);
    }
    assert_eq!(schema.field(18).name(), TABLE_DC_CONVERTERS);
    assert_eq!(schema.field(19).name(), "future_telemetry");
    assert_eq!(schema.metadata()["rpf.rows.future_telemetry"], "1");
    assert_eq!(
        schema.metadata()["raptrix.features.future_telemetry"],
        "true"
    );
    assert!(
        !schema
            .metadata()
            .contains_key("raptrix.features.dc_converters")
    );
    let root = reader.next().context("missing root")??;
    let extension = root
        .column(19)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(
        extension.column(0).as_ref(),
        &Int32Array::from(vec![42]) as &dyn Array
    );
    Ok(())
}

#[test]
fn invalid_input_fails_on_either_side_before_opening_output() -> Result<()> {
    let (good, bad, output) = paths("reject")?;
    let mut batches = empty_canonical_batches();
    batches.insert(TABLE_BUSES, one_bus_batch(None, None)?);
    write_root_rpf(&good, &batches, &RootWriteOptions::default())?;
    std::fs::write(&output, b"untouched")?;
    for defect in [
        "legacy",
        "conflict",
        "unstamped",
        "missing dc",
        "bad type",
        "row count",
        "absent sidecar",
    ] {
        std::fs::copy(&good, &bad)?;
        rewrite_root(&bad, |meta, fields, columns| match defect {
            "legacy" => {
                meta.insert(METADATA_KEY_VERSION.into(), "v0.14.6".into());
                meta.insert(METADATA_KEY_RPF_VERSION.into(), "v0.14.6".into());
            }
            "conflict" => {
                meta.insert(METADATA_KEY_VERSION.into(), "0.14.7".into());
            }
            "unstamped" => {
                meta.remove(METADATA_KEY_VERSION);
                meta.remove(METADATA_KEY_RPF_VERSION);
            }
            "missing dc" => {
                fields.remove(18);
                columns.remove(18);
                meta.remove(&row_count_metadata_key(TABLE_DC_CONVERTERS));
            }
            "bad type" => {
                // Even an ignored zero-row converter table must be canonical.
                let idx = fields
                    .iter()
                    .position(|f| f.name() == TABLE_BRANCHES)
                    .unwrap();
                let DataType::Struct(children) = fields[idx].data_type() else {
                    unreachable!()
                };
                let mut children = children.to_vec();
                let name = children.iter().position(|f| f.name() == "name").unwrap();
                children[name] = Arc::new(Field::new(
                    "name",
                    DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
                    true,
                ));
                let ty = DataType::Struct(children.into());
                columns[idx] = new_null_array(&ty, 1);
                fields[idx] = Field::new(TABLE_BRANCHES, ty, true);
            }
            "row count" => {
                meta.insert(row_count_metadata_key(TABLE_BUSES), "2".into());
            }
            "absent sidecar" => {
                meta.insert(
                    METADATA_KEY_FEATURE_CONTINGENCY_OUTCOMES.into(),
                    "true".into(),
                );
            }
            _ => unreachable!(),
        })?;
        for (source, patch) in [(&bad, &good), (&good, &bad)] {
            assert!(
                apply_rpf_patch(source, patch, &output).is_err(),
                "{defect}: {source:?} + {patch:?}"
            );
            assert_eq!(std::fs::read(&output)?, b"untouched");
        }
    }
    Ok(())
}

fn write_state(path: &Path, id: &str, presence: &str, risk: Option<f64>) -> Result<()> {
    let mut batches = empty_canonical_batches();
    batches.insert(TABLE_BUSES, one_bus_batch(None, None)?);
    batches.insert(
        TABLE_CONTINGENCIES,
        build_contingencies_batch_full(&[ContingencyRow {
            contingency_id: id.into(),
            elements: vec![ContingencyElementRow {
                element_type: "split_bus".into(),
                bus_id: Some(1),
                ..Default::default()
            }],
            ..Default::default()
        }])?,
    );
    let metadata = add_state(&mut batches, presence)?;
    if let Some(score) = risk {
        batches.insert(
            TABLE_CONTINGENCY_OUTCOMES,
            one_row(
                contingency_outcomes_schema(),
                &[
                    ("contingency_id", dictionary(id)?),
                    ("risk_score", Arc::new(Float64Array::from(vec![score]))),
                ],
            )?,
        );
    }
    write_root_rpf_with_metadata(
        path,
        &batches,
        &RootWriteOptions {
            include_solved_state: true,
            include_contingency_outcomes: risk.is_some(),
            ..Default::default()
        },
        &metadata,
    )
}

fn assert_outcomes(path: &Path, risk: Option<f64>) -> Result<()> {
    let meta = rpf_file_metadata(path)?;
    let tables: HashMap<_, _> = read_rpf_tables(path)?.into_iter().collect();
    let key = row_count_metadata_key(TABLE_CONTINGENCY_OUTCOMES);
    if let Some(expected) = risk {
        assert_eq!(meta[METADATA_KEY_FEATURE_CONTINGENCY_OUTCOMES], "true");
        assert_eq!(meta[&key], "1");
        let table = &tables[TABLE_CONTINGENCY_OUTCOMES];
        assert_eq!(table.num_rows(), 1);
        let values = table
            .column_by_name("risk_score")
            .unwrap()
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(values.value(0), expected);
    } else {
        assert!(!tables.contains_key(TABLE_CONTINGENCY_OUTCOMES));
        assert!(!meta.contains_key(METADATA_KEY_FEATURE_CONTINGENCY_OUTCOMES));
        assert!(!meta.contains_key(&key));
    }
    Ok(())
}

#[test]
fn new_base_solve_replaces_outcomes_or_removes_every_trace() -> Result<()> {
    let (source, patch, output) = paths("new_solve")?;
    write_state(&source, "C1", "actual_solved", Some(0.9))?;
    write_state(&patch, "C1", "actual_solved", Some(0.2))?;
    apply_rpf_patch(&source, &patch, &output)?;
    assert_outcomes(&output, Some(0.2))?;

    write_state(&patch, "C1", "actual_solved", None)?;
    apply_rpf_patch(&source, &patch, &output)?;
    assert_outcomes(&output, None)?;

    // A physically padded zero-row sidecar is not a fresh result.
    rewrite_root(&patch, |meta, fields, columns| {
        let ty = DataType::Struct(contingency_outcomes_schema().fields().clone());
        columns.push(new_null_array(&ty, 1));
        fields.push(Field::new(TABLE_CONTINGENCY_OUTCOMES, ty, true));
        meta.insert(
            row_count_metadata_key(TABLE_CONTINGENCY_OUTCOMES),
            "0".into(),
        );
    })?;
    apply_rpf_patch(&source, &patch, &output)?;
    assert_outcomes(&output, None)
}

#[test]
fn metadata_edit_with_copied_solved_labels_is_not_a_solve() -> Result<()> {
    let (source, patch, output) = paths("metadata")?;
    write_state(&source, "C1", "actual_solved", Some(0.7))?;
    let mut batches = empty_canonical_batches();
    batches.insert(TABLE_BUSES, one_bus_batch(None, None)?);
    batches.insert(
        TABLE_SAL_PROVENANCE,
        one_row(
            sal_provenance_schema(),
            &[(
                "baseline_source_case_id",
                Arc::new(StringArray::from(vec!["ignored"])),
            )],
        )?,
    );
    write_root_rpf(
        &patch,
        &batches,
        &RootWriteOptions {
            include_sal_provenance: true,
            ..Default::default()
        },
    )?;
    rewrite_root(&patch, |meta, _, _| {
        meta.insert(METADATA_KEY_CASE_MODE.into(), "solved_snapshot".into());
        meta.insert(
            METADATA_KEY_SOLVED_STATE_PRESENCE.into(),
            "actual_solved".into(),
        );
        meta.insert("rpf.solver.note".into(), "edited".into());
    })?;
    apply_rpf_patch(&source, &patch, &output)?;
    assert_outcomes(&output, Some(0.7))?;
    let metadata = rpf_file_metadata(&output)?;
    assert_eq!(metadata["rpf.solver.note"], "edited");
    assert!(!metadata.contains_key(METADATA_KEY_FEATURE_SAL_PROVENANCE));
    assert!(!metadata.contains_key(&row_count_metadata_key(TABLE_SAL_PROVENANCE)));
    Ok(())
}

#[test]
fn seed_only_transition_does_not_publish_outcomes_in_planning() -> Result<()> {
    let (source, patch, output) = paths("seed")?;
    write_state(&source, "C1", "actual_solved", Some(0.7))?;
    write_state(&patch, "C1", "seed_only", None)?;
    apply_rpf_patch(&source, &patch, &output)?;
    assert_outcomes(&output, None)?;
    let meta = rpf_file_metadata(&output)?;
    assert_eq!(meta[METADATA_KEY_SOLVED_STATE_PRESENCE], "seed_only");
    assert_eq!(meta[&row_count_metadata_key(TABLE_BUSES_SOLVED)], "1");
    Ok(())
}

#[test]
fn validates_outcomes_against_retained_source_contingencies_before_writing() -> Result<()> {
    let (source, patch, output) = paths("foreign_key")?;
    write_state(&source, "C1", "actual_solved", Some(0.7))?;
    write_state(&patch, "C2", "actual_solved", Some(0.9))?;
    std::fs::write(&output, b"untouched")?;
    assert!(apply_rpf_patch(&source, &patch, &output).is_err());
    assert_eq!(std::fs::read(&output)?, b"untouched");
    Ok(())
}
