// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! C ABI round-trip tests for case health inspection.

mod common;

use std::ffi::{CStr, CString};
use std::os::raw::c_char;
use std::path::Path;

use raptrix_cim_arrow::ffi::{
    RPF_HEALTH_HEALTHY, RPF_HEALTH_PATHOLOGICAL, RPF_HEALTH_STRESSED, RpfCaseHealthFFI,
};

unsafe extern "C" {
    fn inspect_rpf_file_c(path: *const c_char) -> *mut RpfCaseHealthFFI;
    fn free_rpf_case_health_ffi(ptr: *mut RpfCaseHealthFFI);
    fn inspect_rpf_file_c_json(path: *const c_char) -> *mut c_char;
    fn free_rpf_case_health_json(json: *mut c_char);
    fn rpf_case_health_last_error() -> *const c_char;
}

unsafe fn last_error_message() -> String {
    unsafe {
        CStr::from_ptr(rpf_case_health_last_error())
            .to_string_lossy()
            .into_owned()
    }
}

#[test]
fn ffi_inspect_roundtrip() -> anyhow::Result<()> {
    let path = common::write_snapshot("ffi_health")?;
    run_ffi_roundtrip(&path);
    std::fs::remove_file(path)?;
    Ok(())
}

#[test]
fn ffi_inspect_invalid_path() {
    let bad = CString::new("definitely-not-an-rpf-file.rpf").unwrap();
    unsafe {
        let health = inspect_rpf_file_c(bad.as_ptr());
        assert!(health.is_null());
        let err = last_error_message();
        assert!(!err.is_empty(), "expected last_error message");
    }
}

fn run_ffi_roundtrip(path: &Path) {
    let c_path = CString::new(path.to_string_lossy().as_bytes()).unwrap();
    unsafe {
        let health = inspect_rpf_file_c(c_path.as_ptr());
        assert!(
            !health.is_null(),
            "inspect_rpf_file_c failed: {}",
            last_error_message()
        );

        let snapshot = &*health;
        assert_eq!(snapshot.buses, 1);
        assert_eq!(snapshot.base_mva, 100.0);
        assert_eq!(snapshot.solve_data_present, 1);
        assert_eq!(snapshot.solver_q_limit_infeasible_count, 0);
        assert_eq!(snapshot.pv_to_pq_switch_count, 1);
        assert!(
            (RPF_HEALTH_HEALTHY..=RPF_HEALTH_PATHOLOGICAL).contains(&snapshot.grade),
            "unexpected grade {}",
            snapshot.grade
        );

        let json = inspect_rpf_file_c_json(c_path.as_ptr());
        assert!(
            !json.is_null(),
            "inspect_rpf_file_c_json failed: {}",
            last_error_message()
        );
        let json_text = CStr::from_ptr(json).to_string_lossy();
        assert!(!json_text.contains('\n'), "JSON must be single-line");
        assert!(json_text.starts_with('{') && json_text.ends_with('}'));
        assert!(json_text.contains("\"grade\":"));
        assert!(json_text.contains("\"reasons\":["));
        assert!(json_text.contains("\"grade_code\":"));
        assert!(json_text.contains(&format!("\"grade_code\":{}", snapshot.grade)));
        assert!(json_text.contains("\"solver_q_limit_infeasible_count\":0"));
        assert!(json_text.contains("\"pv_to_pq_switch_count\":1"));
        free_rpf_case_health_json(json);

        free_rpf_case_health_ffi(health);
    }
}

#[test]
fn ffi_grade_constants_match_rust() {
    use raptrix_cim_arrow::RpfHealthGrade;

    assert_eq!(RPF_HEALTH_HEALTHY, 0);
    assert_eq!(raptrix_cim_arrow::ffi::RPF_HEALTH_CAUTION, 1);
    assert_eq!(RPF_HEALTH_STRESSED, 2);
    assert_eq!(RPF_HEALTH_PATHOLOGICAL, 3);

    let _ = [
        RpfHealthGrade::Healthy,
        RpfHealthGrade::Caution,
        RpfHealthGrade::Stressed,
        RpfHealthGrade::Pathological,
    ];
}
