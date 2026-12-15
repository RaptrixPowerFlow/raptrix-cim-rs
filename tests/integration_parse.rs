use std::fs::File;
use std::io::BufReader;

use anyhow::{Context, Result};
use raptrix_cim_rs::models::base::IdentifiedObject;
use raptrix_cim_rs::parser;
use raptrix_cim_rs::rpf_writer::{
    BusResolutionMode, DetachedIslandPolicy, WriteOptions, read_rpf_tables,
    write_complete_rpf_with_options,
};
use raptrix_cim_rs::test_utils::get_external_cgmes_path;

fn grid_profiles(model: &str, profiles: &[&str]) -> Result<Vec<String>> {
    profiles
        .iter()
        .map(|profile| {
            let path =
                get_external_cgmes_path(model, profile).context("set RAPTRIX_TEST_DATA_ROOT")?;
            anyhow::ensure!(path.is_file(), "missing {model} profile {profile}");
            Ok(path.to_string_lossy().into_owned())
        })
        .collect()
}

#[test]
#[ignore = "requires RAPTRIX_TEST_DATA_ROOT pointing at the CGMES v3.0 data root"]
fn parse_smallgrid_eq_aclinesegment() -> Result<()> {
    let path = get_external_cgmes_path("SmallGrid", "EQ").context("set RAPTRIX_TEST_DATA_ROOT")?;

    let file = File::open(&path)
        .with_context(|| format!("failed to open external CGMES file at {}", path.display()))?;
    let lines = parser::ac_line_segments_from_reader(BufReader::new(file)).with_context(|| {
        format!(
            "failed to parse ACLineSegment elements from {}",
            path.display()
        )
    })?;

    let file = File::open(&path)
        .with_context(|| format!("failed to reopen external CGMES file at {}", path.display()))?;
    let branch_rows =
        parser::branch_rows_from_eq_reader(BufReader::new(file)).with_context(|| {
            format!(
                "failed to map ACLineSegment + Terminal endpoint data from {}",
                path.display()
            )
        })?;

    println!(
        "Parsed {} ACLineSegment elements from {}",
        lines.len(),
        path.display()
    );
    if let Some(first) = lines.first() {
        println!(
            "First ACLineSegment: mRID={} r={:?} x={:?}",
            first.mrid(),
            first.r,
            first.x
        );
    }

    assert!(
        !lines.is_empty(),
        "expected at least one ACLineSegment in SmallGrid EQ"
    );
    assert!(
        !branch_rows.is_empty(),
        "expected at least one ACLineSegment with terminal endpoint data"
    );

    Ok(())
}

#[test]
#[ignore = "requires RAPTRIX_TEST_DATA_ROOT or local CGMES SmallGrid data"]
fn write_smallgrid_rpf_with_optional_node_breaker_tables() -> Result<()> {
    let output_path = std::env::temp_dir().join("smallgrid_node_breaker_optional.rpf");
    let owned_paths = grid_profiles("SmallGrid", &["EQ", "EQBD", "TP"])?;
    let path_refs: Vec<&str> = owned_paths.iter().map(String::as_str).collect();

    let summary = write_complete_rpf_with_options(
        &path_refs,
        output_path.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::Topological,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: false,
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

    let tables = read_rpf_tables(&output_path)?;
    let table_names: Vec<&str> = tables.iter().map(|(name, _)| name.as_str()).collect();
    assert!(table_names.contains(&"node_breaker_detail"));
    assert!(table_names.contains(&"switch_detail"));
    assert!(table_names.contains(&"connectivity_nodes"));
    assert_eq!(summary.node_breaker_rows, summary.switch_detail_rows);

    Ok(())
}

#[test]
#[ignore = "requires local FullGrid external dataset"]
fn write_fullgrid_rpf_with_optional_node_breaker_tables() -> Result<()> {
    let output_path = std::env::temp_dir().join("fullgrid_node_breaker_optional.rpf");
    let owned_paths = grid_profiles("FullGrid", &["EQ", "EQBD", "TP"])?;
    let path_refs: Vec<&str> = owned_paths.iter().map(String::as_str).collect();

    let summary = write_complete_rpf_with_options(
        &path_refs,
        output_path.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::Topological,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: false,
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

    let tables = read_rpf_tables(&output_path)?;
    let node_breaker_table = tables
        .iter()
        .find(|(name, _)| name == "node_breaker_detail")
        .map(|(_, batch)| batch)
        .context("expected node_breaker_detail table in FullGrid output")?;

    assert_eq!(node_breaker_table.num_rows(), summary.node_breaker_rows);
    assert!(summary.connectivity_node_rows > 0);

    Ok(())
}
#[test]
#[ignore = "requires RAPTRIX_TEST_DATA_ROOT pointing at CGMES v3.0 merge with DL profile"]
fn test_smallgrid_diagram_roundtrip() -> Result<()> {
    // Verify diagram_objects and diagram_points tables are emitted with correct metadata when enabled.
    let output_path = std::env::temp_dir().join("smallgrid_diagram_test.rpf");
    let owned_paths = grid_profiles("SmallGrid", &["EQ", "EQBD", "TP", "DL"])?;
    let path_refs: Vec<&str> = owned_paths.iter().map(String::as_str).collect();

    let summary = write_complete_rpf_with_options(
        &path_refs,
        output_path.to_string_lossy().as_ref(),
        &WriteOptions {
            bus_resolution_mode: BusResolutionMode::Topological,
            detached_island_policy: DetachedIslandPolicy::Permissive,
            emit_connectivity_groups: false,
            emit_node_breaker_detail: false,
            emit_diagram_layout: true, // Enable diagram layout emission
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
    let table_names: Vec<&str> = tables.iter().map(|(name, _)| name.as_str()).collect();

    assert!(summary.diagram_object_rows > 0);
    assert!(summary.diagram_point_rows > 0);
    assert!(table_names.contains(&"diagram_objects"));
    assert!(table_names.contains(&"diagram_points"));

    println!(
        "SmallGrid diagram round-trip: {} diagram objects, {} diagram points",
        summary.diagram_object_rows, summary.diagram_point_rows
    );

    Ok(())
}
