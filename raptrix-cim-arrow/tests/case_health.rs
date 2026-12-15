// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Case-health inspector tests (fixtures + optional PSS/E golden RPFs).

mod common;

use std::path::{Path, PathBuf};

use arrow::ipc::reader::FileReader;
use raptrix_cim_arrow::{
    METADATA_KEY_RPF_VERSION, METADATA_KEY_VERSION, RpfHealthGrade, RpfTables,
    SUPPORTED_RPF_VERSIONS, inspect_rpf_case, inspect_rpf_file, read_rpf_tables, rpf_file_metadata,
};

#[test]
fn health_uses_solve_counters_and_requires_canonical_tables() -> anyhow::Result<()> {
    let path = common::write_snapshot("case_health")?;
    let health = inspect_rpf_file(&path)?;
    assert_eq!(health.counts.buses, 1);
    assert_eq!(health.counts.generators, 1);
    assert_eq!(health.convergence.solver_iterations, Some(5));
    assert_eq!(health.convergence.solver_q_limit_infeasible_count, Some(0));
    assert_eq!(health.convergence.pv_to_pq_switch_count, Some(1));
    assert_eq!(health.convergence.pv_to_pq_from_generators_solved, Some(1));
    let mut input = RpfTables::from_read_result(read_rpf_tables(&path)?, rpf_file_metadata(&path)?);
    assert_eq!(inspect_rpf_case(&input)?, health);
    let dc = input.tables.remove("dc_converters").unwrap();
    assert!(inspect_rpf_case(&input).is_err());
    input.tables.insert("dc_converters".to_owned(), dc);
    let old_layout = input.tables["generators_solved"].project(&[0, 1, 4, 5, 6])?;
    input
        .tables
        .insert("generators_solved".to_owned(), old_layout);
    assert!(inspect_rpf_case(&input).is_err());
    std::fs::remove_file(path)?;
    Ok(())
}

fn psse_golden_dir() -> PathBuf {
    std::env::var("RAPTRIX_PSSE_GOLDEN_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| {
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("..")
                .join("..")
                .join("raptrix-psse-rs")
                .join("tests")
                .join("golden")
        })
}

fn golden_rpf(name: &str) -> Option<PathBuf> {
    let path = psse_golden_dir().join(name);
    path.is_file().then_some(path)
}

// The sibling converter can still hold previous baselines. Its version stamp is
// inspected only to select optional examples; the product reader must reject them.
fn current_golden(path: &Path) -> bool {
    let schema = FileReader::try_new(std::fs::File::open(path).unwrap(), None)
        .unwrap()
        .schema();
    let metadata = schema.metadata();
    let version = metadata
        .get(METADATA_KEY_RPF_VERSION)
        .or_else(|| metadata.get(METADATA_KEY_VERSION));
    if let Some(version) = version
        && !SUPPORTED_RPF_VERSIONS.contains(&version.as_str())
    {
        assert!(inspect_rpf_file(path).is_err());
        eprintln!("{}: rejected unsupported {version}", path.display());
        return false;
    }
    true
}

fn assert_health_sane(path: &Path, expect_large: bool) {
    let health = inspect_rpf_file(path).unwrap_or_else(|e| {
        panic!("inspect_rpf_file({}) failed: {e:#}", path.display());
    });
    assert!(
        health.counts.buses > 0,
        "expected buses in {}",
        path.display()
    );
    assert!(
        health.aggregates.base_mva > 0.0,
        "expected positive base_mva in {}",
        path.display()
    );
    assert!(
        !health.reasons.is_empty(),
        "expected at least one reason in {}",
        path.display()
    );
    if expect_large {
        assert!(
            health.counts.buses >= 1_000,
            "expected large case buses in {}",
            path.display()
        );
    }
}

#[test]
fn health_golden_ieee14() {
    let Some(path) = golden_rpf("ieee14.rpf")
        .or_else(|| {
            std::fs::read_dir(psse_golden_dir())
                .ok()?
                .filter_map(|e| e.ok())
                .map(|e| e.path())
                .find(|p| {
                    p.extension().map(|x| x == "rpf").unwrap_or(false)
                        && p.file_stem()
                            .and_then(|s| s.to_str())
                            .map(|s| s.to_ascii_lowercase().contains("ieee14"))
                            .unwrap_or(false)
                })
        })
        .filter(|p| current_golden(p))
    else {
        assert!(
            std::env::var_os("RAPTRIX_PSSE_GOLDEN_DIR").is_none(),
            "configured golden directory lacks a current IEEE 14 case"
        );
        eprintln!("skip health_golden_ieee14: no ieee14 RPF under psse golden dir");
        return;
    };
    assert_health_sane(&path, false);
    let health = inspect_rpf_file(&path).unwrap();
    assert!(health.counts.buses < 500);
}

/// Optional gate against any locally available large converted case.
///
/// Scans the golden directory (or `RAPTRIX_PSSE_GOLDEN_DIR`) for the first
/// current `.rpf` with at least 1,000 buses. A configured directory must supply one.
#[test]
fn health_golden_large_external() {
    let Ok(entries) = std::fs::read_dir(psse_golden_dir()) else {
        assert!(
            std::env::var_os("RAPTRIX_PSSE_GOLDEN_DIR").is_none(),
            "configured golden directory is unreadable"
        );
        eprintln!("skip health_golden_large_external: golden dir not present");
        return;
    };
    let mut candidates: Vec<PathBuf> = entries
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().map(|x| x == "rpf").unwrap_or(false))
        .collect();
    candidates.sort();
    let large = candidates.into_iter().find(|path| {
        if !current_golden(path) {
            return false;
        }
        inspect_rpf_file(path)
            .unwrap_or_else(|e| panic!("{}: {e:#}", path.display()))
            .counts
            .buses
            >= 1_000
    });
    let Some(path) = large else {
        assert!(
            std::env::var_os("RAPTRIX_PSSE_GOLDEN_DIR").is_none(),
            "configured golden directory lacks a current large case"
        );
        eprintln!("skip health_golden_large_external: no large supported RPF present");
        return;
    };
    assert_health_sane(&path, true);
    let health = inspect_rpf_file(&path).unwrap();
    assert!(
        matches!(
            health.grade,
            RpfHealthGrade::Caution | RpfHealthGrade::Stressed | RpfHealthGrade::Healthy
        ),
        "grade={:?} reasons={:?}",
        health.grade,
        health.reasons
    );
    assert!(health.topology.island_count >= 1);
}
