use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, Result};
use arrow::array::{Array, DictionaryArray, Int32Array, ListArray, MapArray, StringArray};
use arrow::datatypes::Int32Type;
use arrow::record_batch::RecordBatch;
use raptrix_cim_rs::arrow_schema::{
    SCHEMA_VERSION, SUPPORTED_RPF_VERSIONS, TABLE_CONNECTIVITY_GROUPS, TABLE_CONNECTIVITY_NODES,
    TABLE_DIAGRAM_OBJECTS, TABLE_DIAGRAM_POINTS, TABLE_DYNAMICS_MODELS, TABLE_NODE_BREAKER_DETAIL,
    TABLE_SWITCH_DETAIL,
};
use raptrix_cim_rs::rpf_writer::{
    BusResolutionMode, DetachedIslandPolicy, WriteOptions, read_rpf_tables, rpf_file_metadata,
    summarize_rpf, write_complete_rpf_with_options,
};

static OUTPUT_COUNTER: AtomicUsize = AtomicUsize::new(0);

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn fixture_path(relative: &str) -> PathBuf {
    repo_root().join(relative)
}

fn unique_temp_rpf_path(label: &str) -> PathBuf {
    let seq = OUTPUT_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "raptrix_cim_rs_{label}_{}_{}.rpf",
        std::process::id(),
        seq
    ))
}

fn write_eq_fixture_with_breaker() -> Result<PathBuf> {
    let path = std::env::temp_dir().join(format!(
        "raptrix_cim_rs_detail_fixture_{}_{}.xml",
        std::process::id(),
        OUTPUT_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let xml = r##"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:cim="http://iec.ch/TC57/2013/CIM-schema-cim16#">
<cim:BaseVoltage rdf:ID="BV230"><BaseVoltage.nominalVoltage>230</BaseVoltage.nominalVoltage></cim:BaseVoltage>
<cim:ConnectivityNode rdf:ID="N1" />
<cim:ConnectivityNode rdf:ID="N2" />
<cim:ACLineSegment rdf:ID="L1"><ConductingEquipment.BaseVoltage rdf:resource="#BV230"/><IdentifiedObject.name>Line 1</IdentifiedObject.name><ACLineSegment.r>0.01</ACLineSegment.r><ACLineSegment.x>0.05</ACLineSegment.x><ACLineSegment.bch>0.001</ACLineSegment.bch></cim:ACLineSegment>
<cim:Terminal rdf:ID="LT1"><Terminal.ConductingEquipment rdf:resource="#L1"/><Terminal.ConnectivityNode rdf:resource="#N1"/><ACDCTerminal.sequenceNumber>1</ACDCTerminal.sequenceNumber></cim:Terminal>
<cim:Terminal rdf:ID="LT2"><Terminal.ConductingEquipment rdf:resource="#L1"/><Terminal.ConnectivityNode rdf:resource="#N2"/><ACDCTerminal.sequenceNumber>2</ACDCTerminal.sequenceNumber></cim:Terminal>
<cim:Breaker rdf:ID="BR1"><IdentifiedObject.name>Breaker 1</IdentifiedObject.name><Switch.open>false</Switch.open><Switch.normalOpen>false</Switch.normalOpen><Switch.retained>true</Switch.retained></cim:Breaker>
<cim:Terminal rdf:ID="BT1"><Terminal.ConductingEquipment rdf:resource="#BR1"/><Terminal.ConnectivityNode rdf:resource="#N1"/><ACDCTerminal.sequenceNumber>1</ACDCTerminal.sequenceNumber></cim:Terminal>
<cim:Terminal rdf:ID="BT2"><Terminal.ConductingEquipment rdf:resource="#BR1"/><Terminal.ConnectivityNode rdf:resource="#N2"/><ACDCTerminal.sequenceNumber>2</ACDCTerminal.sequenceNumber></cim:Terminal>
</rdf:RDF>"##;
    fs::write(&path, xml)?;
    Ok(path)
}

fn table_names(path: &Path) -> Result<Vec<String>> {
    Ok(summarize_rpf(path)?
        .tables
        .into_iter()
        .map(|t| t.table_name)
        .collect())
}

fn dictionary_value_at_int32(array: &DictionaryArray<Int32Type>, row: usize) -> String {
    let value_index = array.keys().value(row) as usize;
    array
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dictionary values should be StringArray")
        .value(value_index)
        .to_string()
}

fn table<'a>(tables: &'a [(String, RecordBatch)], name: &str) -> &'a RecordBatch {
    &tables.iter().find(|(key, _)| key == name).unwrap().1
}

fn dict<'a>(batch: &'a RecordBatch, name: &str) -> &'a DictionaryArray<Int32Type> {
    batch
        .column_by_name(name)
        .unwrap()
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap()
}

#[test]
fn legacy_v060_fixtures_are_rejected_with_clear_error() {
    let mut observed_any_fixture = false;
    for file_name in [
        "realgrid_rpf_v0.6.0.rpf",
        "realgrid_rpf_v0.6.0_node_breaker.rpf",
    ] {
        let path = fixture_path(&format!("tests/data/external/{file_name}"));
        if !path.is_file() {
            continue;
        }
        observed_any_fixture = true;

        let err_text = summarize_rpf(&path)
            .expect_err("v0.6.0 fixture should be rejected")
            .to_string();

        assert!(
            err_text.contains("unsupported RPF version '0.6.0'"),
            "error should mention unsupported v0.6.0 for {} but was: {}",
            file_name,
            err_text
        );
    }
    if !observed_any_fixture {
        eprintln!(
            "Skipping legacy fixture assertions: no v0.6.0 fixtures found in tests/data/external"
        );
    }
}

#[test]
fn supported_external_v3_fixtures_match_expected_optional_tables() -> Result<()> {
    let cases = [
        ("smallgrid_v3.0_eq.rpf", false),
        ("smallgrid_v3.0_eq_tp.rpf", false),
        ("smallgrid_v3.0_eq_tp_dl.rpf", true),
        ("realgrid_v3.0_eq.rpf", false),
        ("realgrid_v3.0_eq_tp.rpf", false),
        ("fullgrid_v3.0_eq.rpf", false),
        ("smallgrid_v3.0_full.rpf", false),
    ];

    for (file_name, expects_diagram_tables) in cases {
        let path = fixture_path(&format!("tests/data/external/{file_name}"));
        if !path.is_file() {
            continue;
        }
        let summary = summarize_rpf(&path)
            .with_context(|| format!("failed to summarize fixture {}", path.display()))?;
        let metadata = rpf_file_metadata(&path)
            .with_context(|| format!("failed to read metadata from {}", path.display()))?;

        let version = metadata
            .get("rpf_version")
            .or_else(|| metadata.get("raptrix.version"))
            .context("missing rpf_version metadata")?;
        assert!(
            SUPPORTED_RPF_VERSIONS.contains(&version.as_str()),
            "fixture {} should stay on a supported version, got {}",
            file_name,
            version
        );

        let names: Vec<&str> = summary
            .tables
            .iter()
            .map(|table| table.table_name.as_str())
            .collect();
        assert!(
            !names.contains(&TABLE_CONNECTIVITY_GROUPS),
            "fixture {} should not include connectivity_groups",
            file_name
        );
        assert!(
            !names.contains(&TABLE_NODE_BREAKER_DETAIL),
            "fixture {} should not include node_breaker_detail",
            file_name
        );
        assert!(
            !names.contains(&TABLE_SWITCH_DETAIL),
            "fixture {} should not include switch_detail",
            file_name
        );
        assert!(
            !names.contains(&TABLE_CONNECTIVITY_NODES),
            "fixture {} should not include connectivity_nodes",
            file_name
        );

        assert_eq!(
            names.contains(&TABLE_DIAGRAM_OBJECTS),
            expects_diagram_tables,
            "fixture {} diagram_objects presence mismatch",
            file_name
        );
        assert_eq!(
            names.contains(&TABLE_DIAGRAM_POINTS),
            expects_diagram_tables,
            "fixture {} diagram_points presence mismatch",
            file_name
        );
    }

    // Treat external fixture assertions as optional in repositories where
    // those binary fixture files are not checked in.
    if cases
        .iter()
        .all(|(file_name, _)| !fixture_path(&format!("tests/data/external/{file_name}")).is_file())
    {
        eprintln!("Skipping external v3 fixture assertions: no matching .rpf fixtures found");
    }

    Ok(())
}

#[test]
fn eq_without_tp_omits_empty_connectivity_groups() -> Result<()> {
    let eq_path = write_eq_fixture_with_breaker()?;
    let eq_owned = eq_path.to_string_lossy().into_owned();
    let inputs = vec![eq_owned.as_str()];

    let topological_output = unique_temp_rpf_path("detail_topological");
    let topological_summary = write_complete_rpf_with_options(
        &inputs,
        topological_output.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::Topological,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: false,
            emit_node_breaker_detail: false,
            emit_diagram_layout: true,
            contingencies_are_stub: false,
            dynamics_are_stub: false,
            base_mva: 100.0,
            frequency_hz: 60.0,
            study_name: None,
            timestamp_utc: None,
            ..Default::default()
        },
    )?;
    let topological_tables = table_names(&topological_output)?;
    assert_eq!(topological_tables.len(), 19);
    assert!(
        topological_tables
            .iter()
            .any(|name| name == "dc_converters")
    );
    assert!(
        !topological_tables
            .iter()
            .any(|name| name == TABLE_CONNECTIVITY_GROUPS)
    );
    assert!(
        !topological_tables
            .iter()
            .any(|name| name == TABLE_NODE_BREAKER_DETAIL)
    );
    assert!(
        !topological_tables
            .iter()
            .any(|name| name == TABLE_SWITCH_DETAIL)
    );
    assert!(
        !topological_tables
            .iter()
            .any(|name| name == TABLE_CONNECTIVITY_NODES)
    );
    assert!(
        !topological_tables
            .iter()
            .any(|name| name == TABLE_DIAGRAM_OBJECTS)
    );
    assert!(
        !topological_tables
            .iter()
            .any(|name| name == TABLE_DIAGRAM_POINTS)
    );
    assert_eq!(topological_summary.connectivity_groups_rows, 0);
    assert_eq!(topological_summary.node_breaker_rows, 1);

    let connectivity_output = unique_temp_rpf_path("detail_connectivity");
    let connectivity_summary = write_complete_rpf_with_options(
        &inputs,
        connectivity_output.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::ConnectivityDetail,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: true,
            emit_node_breaker_detail: false,
            emit_diagram_layout: true,
            contingencies_are_stub: false,
            dynamics_are_stub: false,
            base_mva: 100.0,
            frequency_hz: 60.0,
            study_name: None,
            timestamp_utc: None,
            ..Default::default()
        },
    )?;
    let connectivity_tables = table_names(&connectivity_output)?;
    assert_eq!(connectivity_tables.len(), 19);
    assert!(
        connectivity_tables
            .iter()
            .any(|name| name == "dc_converters")
    );
    assert!(
        !connectivity_tables
            .iter()
            .any(|name| name == TABLE_CONNECTIVITY_GROUPS)
    );
    assert!(
        !connectivity_tables
            .iter()
            .any(|name| name == TABLE_NODE_BREAKER_DETAIL)
    );
    assert!(
        !connectivity_tables
            .iter()
            .any(|name| name == TABLE_SWITCH_DETAIL)
    );
    assert!(
        !connectivity_tables
            .iter()
            .any(|name| name == TABLE_CONNECTIVITY_NODES)
    );
    assert!(
        connectivity_summary.final_bus_count >= topological_summary.final_bus_count,
        "connectivity detail should not reduce bus count"
    );

    let node_breaker_output = unique_temp_rpf_path("detail_node_breaker");
    let node_breaker_summary = write_complete_rpf_with_options(
        &inputs,
        node_breaker_output.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::ConnectivityDetail,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: true,
            emit_node_breaker_detail: true,
            emit_diagram_layout: true,
            contingencies_are_stub: false,
            dynamics_are_stub: false,
            base_mva: 100.0,
            frequency_hz: 60.0,
            study_name: None,
            timestamp_utc: None,
            ..Default::default()
        },
    )?;
    let node_breaker_tables = table_names(&node_breaker_output)?;
    assert_eq!(node_breaker_tables.len(), 22);
    assert!(
        node_breaker_tables
            .iter()
            .any(|name| name == "dc_converters")
    );
    assert!(
        !node_breaker_tables
            .iter()
            .any(|name| name == TABLE_CONNECTIVITY_GROUPS)
    );
    assert!(
        node_breaker_tables
            .iter()
            .any(|name| name == TABLE_NODE_BREAKER_DETAIL)
    );
    assert!(
        node_breaker_tables
            .iter()
            .any(|name| name == TABLE_SWITCH_DETAIL)
    );
    assert!(
        node_breaker_tables
            .iter()
            .any(|name| name == TABLE_CONNECTIVITY_NODES)
    );
    assert_eq!(
        node_breaker_summary.node_breaker_rows, node_breaker_summary.switch_detail_rows,
        "node breaker and switch detail rows should stay aligned"
    );
    assert_eq!(
        node_breaker_summary.connectivity_node_rows, node_breaker_summary.final_bus_count,
        "connectivity-detail mode should expose one connectivity_nodes row per final bus in this fixture"
    );

    for output in [topological_output, connectivity_output, node_breaker_output] {
        let metadata = rpf_file_metadata(&output)?;
        assert!(!metadata.contains_key("raptrix.features.connectivity_groups"));
        assert!(!metadata.contains_key("raptrix.features.dc_converters"));
        assert_eq!(
            metadata.get("rpf_version"),
            Some(&SCHEMA_VERSION.to_string())
        );
        assert_eq!(
            metadata.get("raptrix.version"),
            Some(&SCHEMA_VERSION.to_string())
        );
        let _ = fs::remove_file(output);
    }
    let _ = fs::remove_file(eq_path);

    Ok(())
}

#[test]
fn tp_groups_follow_materialized_buses_and_switches() -> Result<()> {
    let eq = write_eq_fixture_with_breaker()?;
    let xml = fs::read_to_string(&eq)?.replace(
        r##"<cim:Terminal rdf:ID="BT2"><Terminal.ConductingEquipment rdf:resource="#BR1"/><Terminal.ConnectivityNode rdf:resource="#N2"/>"##,
        r##"<cim:ConnectivityNode rdf:ID="N3"/><cim:Terminal rdf:ID="BT2"><Terminal.ConductingEquipment rdf:resource="#BR1"/><Terminal.ConnectivityNode rdf:resource="#N3"/>"##,
    );
    fs::write(&eq, xml)?;
    let tp = unique_temp_rpf_path("groups_TP").with_extension("xml");
    fs::write(
        &tp,
        r##"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:cim="http://iec.ch/TC57/2013/CIM-schema-cim16#">
<cim:TopologicalNode rdf:ID="TN1">
  <IdentifiedObject.name>North yard</IdentifiedObject.name>
  <TopologicalNode.BaseVoltage rdf:resource="#BV230"/>
  <TopologicalNode.ConnectivityNodes rdf:resource="#N3"/>
  <TopologicalNode.ConnectivityNodes rdf:resource="#N1"/>
</cim:TopologicalNode>
<cim:ConnectivityNode rdf:about="#N1"><ConnectivityNode.TopologicalNode rdf:resource="#TN1"/></cim:ConnectivityNode>
<cim:ConnectivityNode rdf:about="#N2"><ConnectivityNode.TopologicalNode rdf:resource="#TN2"/></cim:ConnectivityNode>
</rdf:RDF>"##,
    )?;
    let inputs = [eq.to_str().unwrap(), tp.to_str().unwrap()];
    for (mode, node_breaker, groups_only, prune) in [
        (BusResolutionMode::Topological, false, false, false),
        (BusResolutionMode::Topological, true, false, false),
        (BusResolutionMode::ConnectivityDetail, true, false, false),
        (BusResolutionMode::ConnectivityDetail, false, true, false),
        (BusResolutionMode::ConnectivityDetail, true, false, true),
    ] {
        let output = unique_temp_rpf_path("groups");
        let summary = write_complete_rpf_with_options(
            &inputs,
            output.to_str().unwrap(),
            &WriteOptions {
                bus_resolution_mode: mode,
                emit_node_breaker_detail: node_breaker,
                emit_connectivity_groups: groups_only,
                detached_island_policy: if prune {
                    DetachedIslandPolicy::PruneDetached
                } else {
                    DetachedIslandPolicy::Permissive
                },
                ..Default::default()
            },
        )?;
        let tables = read_rpf_tables(&output)?;
        let metadata = rpf_file_metadata(&output)?;
        let collapsed = mode == BusResolutionMode::Topological;
        assert_eq!(
            summary.final_bus_count,
            if collapsed || prune { 2 } else { 3 }
        );
        assert_eq!(summary.tables_emitted, tables.len());
        assert_eq!(tables[18].0, "dc_converters");
        let has_groups = node_breaker || groups_only;
        assert_eq!(
            summary.connectivity_groups_rows,
            if has_groups { 2 } else { 0 }
        );
        assert_eq!(
            tables
                .iter()
                .any(|(name, _)| name == TABLE_CONNECTIVITY_GROUPS),
            has_groups
        );
        assert_eq!(
            metadata
                .get("raptrix.features.connectivity_groups")
                .map(String::as_str),
            has_groups.then_some("true")
        );
        if has_groups {
            let groups = table(&tables, TABLE_CONNECTIVITY_GROUPS);
            assert_eq!(groups.num_rows(), 2);
            let tp_ids = dict(groups, "topological_node_mrid");
            assert_eq!(dictionary_value_at_int32(tp_ids, 0), "TN1");
            assert_eq!(dictionary_value_at_int32(tp_ids, 1), "TN2");
            let members = groups
                .column_by_name("connectivity_node_mrids")
                .unwrap()
                .as_any()
                .downcast_ref::<ListArray>()
                .unwrap()
                .value(0);
            let members = members.as_any().downcast_ref::<StringArray>().unwrap();
            let count = groups
                .column_by_name("connectivity_count")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(members.len(), if prune { 1 } else { 2 });
            assert_eq!(count.value(0) as usize, members.len());
            assert_eq!(members.value(0), "N1");
            if !prune {
                assert_eq!(members.value(1), "N3");
            }
        }
        for name in [
            TABLE_NODE_BREAKER_DETAIL,
            TABLE_SWITCH_DETAIL,
            TABLE_CONNECTIVITY_NODES,
        ] {
            assert_eq!(
                tables.iter().any(|(key, _)| key == name),
                node_breaker && !prune
            );
        }
        if node_breaker && !prune {
            let switches = table(&tables, TABLE_SWITCH_DETAIL);
            assert_eq!(
                dictionary_value_at_int32(dict(switches, "name"), 0),
                "Breaker 1"
            );
            let nodes = table(&tables, TABLE_CONNECTIVITY_NODES);
            assert_eq!(nodes.num_rows(), 3);
            assert_eq!(
                dictionary_value_at_int32(dict(nodes, "topological_node_mrid"), 2),
                "TN1"
            );
            let bus_ids = nodes
                .column_by_name("bus_id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            assert_eq!(bus_ids.null_count(), 0);
            assert_eq!(bus_ids.value(2), if collapsed { 1 } else { 3 });
        }
        fs::remove_file(output)?;
    }
    fs::remove_file(eq)?;
    fs::remove_file(tp)?;
    Ok(())
}

#[test]
fn switched_shunt_banks_join_on_strings_not_dictionary_offsets() -> Result<()> {
    let eq = write_eq_fixture_with_breaker()?;
    let xml = fs::read_to_string(&eq)?.replace("</rdf:RDF>", r##"
<cim:Terminal rdf:ID="S1"><Terminal.ConductingEquipment rdf:resource="#CAP"/><Terminal.ConnectivityNode rdf:resource="#N1"/></cim:Terminal>
<cim:Terminal rdf:ID="S2"><Terminal.ConductingEquipment rdf:resource="#"/><Terminal.ConnectivityNode rdf:resource="#N1"/></cim:Terminal>
<cim:Terminal rdf:ID="S3"><Terminal.ConductingEquipment rdf:resource="#BANK"/><Terminal.ConnectivityNode rdf:resource="#N1"/></cim:Terminal>
</rdf:RDF>"##);
    fs::write(&eq, xml)?;
    let sv = unique_temp_rpf_path("shunts_SV").with_extension("xml");
    fs::write(
        &sv,
        r##"<rdf:RDF xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#" xmlns:cim="http://iec.ch/TC57/2013/CIM-schema-cim16#">
<cim:SvShuntCompensator rdf:ID="state1"><SvShuntCompensator.ShuntCompensator rdf:resource="#CAP"/><SvShuntCompensator.bSteps>0.1</SvShuntCompensator.bSteps></cim:SvShuntCompensator>
<cim:SvShuntCompensator rdf:ID="state2"><SvShuntCompensator.ShuntCompensator rdf:resource="#"/><SvShuntCompensator.bSteps>-0.1</SvShuntCompensator.bSteps><SvShuntCompensator.bSteps>-0.2</SvShuntCompensator.bSteps></cim:SvShuntCompensator>
<cim:SvShuntCompensator rdf:ID="state3"><SvShuntCompensator.ShuntCompensator rdf:resource="#BANK"/><SvShuntCompensator.bSteps>-0.3</SvShuntCompensator.bSteps></cim:SvShuntCompensator>
</rdf:RDF>"##,
    )?;
    let output = unique_temp_rpf_path("shunts");
    write_complete_rpf_with_options(
        &[eq.to_str().unwrap(), sv.to_str().unwrap()],
        output.to_str().unwrap(),
        &WriteOptions::default(),
    )?;
    let tables = read_rpf_tables(&output)?;
    let parents = table(&tables, "switched_shunts");
    let banks = table(&tables, "switched_shunt_banks");
    let parent_ids = dict(parents, "shunt_id");
    let bank_ids = dict(banks, "shunt_id");
    for batch in [parents, banks] {
        assert_eq!(batch.num_rows(), 3);
        assert!(!batch.schema().field_with_name("shunt_id")?.is_nullable());
        assert_eq!(dict(batch, "shunt_id").null_count(), 0);
    }
    let mrids = parents
        .column_by_name("mrid")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(mrids.value(0), "CAP");
    assert!(mrids.is_null(1));
    assert_eq!(mrids.value(2), "BANK");
    assert_ne!(parent_ids.key(1), bank_ids.key(0));
    for (i, expected) in ["CAP", "1_shunt_2", "BANK"].iter().enumerate() {
        assert_eq!(dictionary_value_at_int32(parent_ids, i), *expected);
    }
    for (i, expected) in ["1_shunt_2", "1_shunt_2", "BANK"].iter().enumerate() {
        assert_eq!(dictionary_value_at_int32(bank_ids, i), *expected);
    }
    fs::remove_file(output)?;
    fs::remove_file(eq)?;
    fs::remove_file(sv)?;
    Ok(())
}

#[test]
fn smart_valve_custom_dy_model_round_trips_into_dynamics_models() -> Result<()> {
    let eq_path = fixture_path("tests/data/fixtures/smart_valve_demo_EQ.xml");
    let dy_path = fixture_path("tests/data/fixtures/smart_valve_demo_DY.xml");
    let output_path = unique_temp_rpf_path("smart_valve_custom_dy");

    let eq_owned = eq_path.to_string_lossy().into_owned();
    let dy_owned = dy_path.to_string_lossy().into_owned();
    let inputs = vec![eq_owned.as_str(), dy_owned.as_str()];

    let _summary = write_complete_rpf_with_options(
        &inputs,
        output_path.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::Topological,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: false,
            emit_node_breaker_detail: false,
            emit_diagram_layout: false,
            contingencies_are_stub: false,
            dynamics_are_stub: false,
            base_mva: 100.0,
            frequency_hz: 60.0,
            study_name: None,
            timestamp_utc: None,
            ..Default::default()
        },
    )?;

    let tables = read_rpf_tables(&output_path)?;
    let (_, dynamics_batch) = tables
        .iter()
        .find(|(name, _)| name == TABLE_DYNAMICS_MODELS)
        .context("missing dynamics_models table")?;

    let model_type_col = dynamics_batch
        .column(2)
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .context("dynamics_models.model_type should be Dictionary<Int32, Utf8>")?;
    let params_col = dynamics_batch
        .column(3)
        .as_any()
        .downcast_ref::<MapArray>()
        .context("dynamics_models.params should be Map<String, Float64>")?;

    let mut found_custom_type = false;
    let mut found_source_dy = false;
    for row in 0..dynamics_batch.num_rows() {
        let model_type = dictionary_value_at_int32(model_type_col, row);
        if model_type == "raptrix.smart_valve.v1" {
            found_custom_type = true;
            if params_col.value_length(row) > 0 {
                let entries = params_col.value(row);
                let entry_keys = entries
                    .column(0)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .context("map key column should be StringArray")?;
                for idx in 0..entry_keys.len() {
                    if entry_keys.value(idx) == "source_dy" {
                        found_source_dy = true;
                        break;
                    }
                }
            }
        }
    }

    assert!(
        found_custom_type,
        "expected raptrix.smart_valve.v1 in dynamics_models.model_type"
    );
    assert!(
        found_source_dy,
        "expected source_dy provenance key for custom DY model row"
    );

    let _ = fs::remove_file(output_path);
    Ok(())
}
