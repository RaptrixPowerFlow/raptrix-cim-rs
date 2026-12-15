// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! A synthetic, canonical snapshot shared by the reader and both health APIs.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Result;
use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int32Array, RecordBatch, StringArray,
    StringDictionaryBuilder, TimestampMicrosecondArray, new_null_array,
};
use arrow::datatypes::Int32Type;
use raptrix_cim_arrow::{
    ContingencyElementRow, ContingencyRow, METADATA_KEY_CASE_MODE,
    METADATA_KEY_SOLVED_STATE_PRESENCE, RPF_VERSION, RootWriteOptions, all_table_schemas,
    build_contingencies_batch_full, solved_state_table_schemas, table_schema,
    write_root_rpf_with_metadata,
};

fn dict(value: &str) -> ArrayRef {
    let mut builder = StringDictionaryBuilder::<Int32Type>::new();
    builder.append_value(value);
    Arc::new(builder.finish())
}

fn text(value: &str) -> ArrayRef {
    Arc::new(StringArray::from(vec![value]))
}

fn int(value: i32) -> ArrayRef {
    Arc::new(Int32Array::from(vec![value]))
}

fn number(value: f64) -> ArrayRef {
    Arc::new(Float64Array::from(vec![value]))
}

fn flag(value: bool) -> ArrayRef {
    Arc::new(BooleanArray::from(vec![value]))
}

fn timestamp() -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from(vec![1_700_000_000_123_456]).with_timezone("UTC"))
}

pub fn write_snapshot(name: &str) -> Result<PathBuf> {
    let path = std::env::temp_dir().join(format!("raptrix_{name}_{}.rpf", std::process::id()));
    let mut tables: HashMap<_, _> = all_table_schemas()
        .into_iter()
        .chain(solved_state_table_schemas())
        .map(|(name, schema)| (name, RecordBatch::new_empty(Arc::new(schema))))
        .collect();
    let mut add_row = |table: &'static str, values: &[(&str, ArrayRef)]| -> Result<()> {
        let schema = table_schema(table).unwrap();
        let mut columns: Vec<_> = schema
            .fields()
            .iter()
            .map(|f| new_null_array(f.data_type(), 1))
            .collect();
        for (name, value) in values {
            columns[schema.index_of(name)?] = value.clone();
        }
        tables.insert(table, RecordBatch::try_new(Arc::new(schema), columns)?);
        Ok(())
    };
    add_row(
        "metadata",
        &[
            ("base_mva", number(100.0)),
            ("frequency_hz", number(60.0)),
            ("study_name", dict("synthetic")),
            ("timestamp_utc", timestamp()),
            ("raptrix_version", text(RPF_VERSION)),
            ("is_planning_case", flag(false)),
            ("source_case_id", dict("sample")),
            ("snapshot_timestamp_utc", timestamp()),
            ("case_fingerprint", text("sample")),
            ("validation_mode", dict("solver_export")),
            ("case_mode", dict("solved_snapshot")),
            ("solved_state_presence", dict("actual_solved")),
            ("solver_version", text("synthetic")),
            ("solver_iterations", int(5)),
            ("solver_accuracy", number(1e-9)),
            ("solver_mode", dict("newton_raphson")),
            ("solver_q_limit_infeasible_count", int(0)),
            ("pv_to_pq_switch_count", int(1)),
            ("modern_grid_profile", flag(false)),
            ("has_ibr", flag(false)),
            ("has_smart_valve", flag(false)),
            ("has_multi_terminal_dc", flag(false)),
        ],
    )?;
    add_row(
        "buses",
        &[
            ("bus_id", int(1)),
            ("name", dict("Test bus")),
            ("type", dict("PV")),
            ("p_sched", number(0.0)),
            ("q_sched", number(0.0)),
            ("v_mag_set", number(1.0)),
            ("v_ang_set", number(0.0)),
            ("q_min", number(-0.3)),
            ("q_max", number(0.3)),
            ("g_shunt", number(0.0)),
            ("b_shunt", number(0.0)),
            ("area", int(1)),
            ("zone", int(1)),
            ("v_min", number(0.95)),
            ("v_max", number(1.05)),
            ("p_min_agg", number(0.0)),
            ("p_max_agg", number(1.0)),
            ("nominal_kv", number(138.0)),
            ("bus_uuid", dict("bus-1")),
            ("qd_load_pu", number(0.0)),
            ("qg_sched_pu", number(0.0)),
        ],
    )?;
    add_row(
        "generators",
        &[
            ("generator_id", int(1)),
            ("bus_id", int(1)),
            ("mrid", text("G1")),
            ("unit_type", text("SYNC")),
            ("hierarchy_level", text("unit")),
            ("status", flag(true)),
            ("is_ibr", flag(false)),
            ("p_sched_mw", number(0.0)),
            ("q_sched_mvar", number(0.0)),
            ("p_min_mw", number(0.0)),
            ("p_max_mw", number(100.0)),
            ("q_min_mvar", number(-30.0)),
            ("q_max_mvar", number(30.0)),
            ("mbase_mva", number(100.0)),
        ],
    )?;
    add_row(
        "buses_solved",
        &[
            ("bus_id", int(1)),
            ("v_mag_pu", number(0.98)),
            ("v_ang_deg", number(0.0)),
            ("bus_type_solved", dict("PQ")),
            ("provenance", dict("actual_solved")),
        ],
    )?;
    add_row(
        "generators_solved",
        &[
            ("bus_id", int(1)),
            ("id", dict("G1")),
            ("p_actual_pu", number(0.0)),
            ("q_actual_pu", number(0.3)),
            ("p_mw", number(0.0)),
            ("q_mvar", number(30.0)),
            ("status", flag(true)),
            ("pv_to_pq", flag(true)),
            ("provenance", dict("actual_solved")),
        ],
    )?;
    add_row(
        "q_limits_solved",
        &[("bus_id", int(1)), ("q_net_target_pu", number(0.3))],
    )?;
    add_row(
        "feasibility_certificate_buses",
        &[
            ("bus_id", int(1)),
            ("is_pv", flag(true)),
            ("switched_to_pq", flag(true)),
        ],
    )?;
    add_row(
        "contingency_outcomes",
        &[
            ("contingency_id", dict("TRIP_G1")),
            ("risk_score", number(0.91)),
            ("cleared_by_reserves", flag(false)),
            ("voltage_collapse_flag", flag(false)),
            ("recovery_possible", flag(true)),
            ("recovery_time_min", number(12.0)),
            ("greedy_reserve_summary", text("synthetic")),
        ],
    )?;
    add_row(
        "scenario_context",
        &[
            ("scenario_context_id", int(1)),
            ("case_id", text("sample")),
            ("source_type", text("real_time")),
            ("priority", text("medium")),
            ("planning_feedback_flag", flag(false)),
            ("created_timestamp_utc", timestamp()),
            ("hour_ahead_uncertainty_band", number(0.1)),
            ("commitment_source", text("study")),
            ("real_time_discovery", flag(true)),
        ],
    )?;
    add_row(
        "sal_provenance",
        &[
            ("baseline_source_case_id", text("sample")),
            ("is_sal_enhanced", flag(true)),
            ("sal_enhancement_timestamp", timestamp()),
            ("convergence_iterations", int(15)),
        ],
    )?;
    tables.insert(
        "contingencies",
        build_contingencies_batch_full(&[ContingencyRow {
            contingency_id: "TRIP_G1".into(),
            elements: vec![ContingencyElementRow {
                element_type: "gen_trip".into(),
                bus_id: Some(1),
                gen_id: Some("G1".into()),
                status_change: true,
                ..Default::default()
            }],
            ..Default::default()
        }])?,
    );
    let options = RootWriteOptions {
        include_solved_state: true,
        include_q_limits_solved: true,
        include_feasibility_certificate_buses: true,
        include_contingency_outcomes: true,
        include_scenario_context: true,
        include_sal_provenance: true,
        ..Default::default()
    };
    let metadata = HashMap::from([
        (
            METADATA_KEY_CASE_MODE.to_owned(),
            "solved_snapshot".to_owned(),
        ),
        (
            METADATA_KEY_SOLVED_STATE_PRESENCE.to_owned(),
            "actual_solved".to_owned(),
        ),
    ]);
    write_root_rpf_with_metadata(&path, &tables, &options, &metadata)?;
    Ok(path)
}
