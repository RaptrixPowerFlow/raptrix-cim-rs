# Changelog

All notable changes to this project are documented in this file.

The format is based on Keep a Changelog. Crate and schema versions are independent.
Compatibility statements apply only to the release in which they appear.

Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power

Copyright (c) 2026 Raptrix Power

## Converter 0.8.1 — Active-island case-health grading (2026-12-19)

### Converter release: Crate version 0.8.1 (raptrix-cim-arrow) / 0.8.1 (raptrix-cim-rs) | Arrow schema v0.14.7

- Grade topology fragmentation in `grade_case` using active electrical islands (`1 + detached_active_network_island_count > 4` => `Pathological`) and report dead isolated single-bus stubs as `Caution`.

## Converter 0.8.0 — RPF v0.14.7 clean-cut schema contract (2026-12-14)

### Converter release: Crate version 0.8.0 (raptrix-cim-arrow) / 0.8.0 (raptrix-cim-rs) | Arrow schema v0.14.7

**Breaking pre-freeze exception.** Writers emit `v0.14.7`. Readers accept only `v0.14.7` or `0.14.7`.
Re-emit older cases from authoritative inputs; do not restamp them. `v0.15.0` remains reserved for the external freeze.
See [migration instructions](MIGRATION.md) for the new joins and wire types.

- Require `dc_converters` as root table 19, even with zero terminals. Remove its writer option and feature flag. Reject alternative snapshot layouts.
- Use `Dictionary(Int32, Utf8)` for equipment name dictionaries and non-null switched-shunt parent and bank IDs. Standardize timestamps on UTC microseconds, including `computational_load_profiles.model_verified_utc` in place of `model_verified_unix`.
- Keep per-unit end admittances on branches only, separate from bus shunts and total line charging. Use `facts_devices` as the sole FACTS input.
- Move facility flags and optional tags to `facility_memberships`, solver results for contingencies to `contingency_outcomes`, SAL lineage to `sal_provenance`, and upgrade records to `model_upgrade_audit`. Move advisory fields to `scenario_context`.
- Derive optional features from logical rows. Preserve converter sidecars on solve patches and clear obsolete contingency outcomes on a fresh base solve. Include populated `connectivity_groups` with node-breaker detail.
- Remove the Rust `parquet` crate and the ignored SmallGrid dump `smallgrid_branches.parquet`. `.rpf` stays Arrow IPC via Rust `arrow` **59.3.0**. PyArrow stays **25.0.1** in `raptrix-core`. arrow-rs 60 and PyArrow 26 are not adopted: their new surface is Parquet, and an official PyArrow wheel still compiles Parquet into `arrow.dll`.

## Converter 0.7.7 — RPF v0.14.6 computational-load screening fields (2026-11-11)

### Converter release: Crate version 0.7.7 (raptrix-cim-arrow) / 0.7.7 (raptrix-cim-rs) | Arrow schema v0.14.6

Writers emit **v0.14.6**. Readers accept **`v0.14.6` / `0.14.6` and `v0.14.5` / `0.14.5`**. A v0.14.5 file pads eight trailing `computational_load_profiles` columns null. The 18 canonical tables are unchanged. `v0.15.0` stays reserved.

- Optional `it_pe_fraction`, `cooling_fraction`, `cooling_trip_v_pu`, `multi_sag_count`, `multi_sag_window_s`, `envelope_preset`, `model_verified_unix`, and `qualified_change_pending`.
- `envelope_preset` is an open string. Reference tags are `nerc_prc_029_2026`, `pjm_att_d2_2026`, `ercot_nogrr_282_2026`, and `wecc_llb_2026`. A custom tag is valid. No curve is stored in the tag.
- Recovery math and secondary overvoltage screening stay in the consumer. This crate only checks ranges.

## Converter 0.7.6 — RPF v0.14.5 dynamics vocabulary (2026-10-16)

### Converter release: Crate version 0.7.6 (raptrix-cim-arrow) / 0.7.6 (raptrix-cim-rs) | Arrow schema v0.14.5

Writers emit **v0.14.5**. Readers accept **`v0.14.5` / `0.14.5` only**. v0.14.4 and every older stamp are rejected. Re-export. There is no key alias and no pad-forward. Tables and columns are unchanged. `v0.15.0` stays reserved.

- Positional `dynamics_models.params` keys are `p1`..`pN`. `p0` is not legal.
- Dictionary names must not equal `pN`, `iconN`, `conN`, or the provenance keys (`source_dyr`, `source_dy`, `params_named`, `icon_count`, `con_count`, `dict_code`, `token_count_mismatch`, `source_cim_class`, `psse_equiv`, `model_mapped`).
- `WTTQA1` power breakpoints are `pwr1`..`pwr4`. The ANDES names `p1`..`p4` collided with positional keys, so a first-key lookup of `p1` returned the flag. `spd1`..`spd4` are unchanged.
- `classical_params` for `GENROU`, `GENROE`, `GENSAL`, `GENSAE`, and `GENCLS` uses dictionary columns `H`, `D`, and `xd_prime`. `GENCLS` has no `xd_prime`.
- CIM Dynamics writes dictionary or CIM attribute names once. It does not also write a positional `pN` copy of a named column.

## Converter 0.7.5 — named dynamics dictionary (schema stays v0.14.4) (2026-10-11)

### Converter release: Crate version 0.7.5 (raptrix-cim-arrow) / 0.7.5 (raptrix-cim-rs) | Arrow schema v0.14.4

The interchange stamp stays **v0.14.4**. This crate adds a PSS/E dynamics dictionary and a CIM Dynamics reader. No new required table and no new required column.

- `raptrix-cim-arrow::dyn_dictionary` names ICON/CON columns for the synchronous, exciter, governor, PSS, and WECC renewable models whose record lengths are fixed. `export_dyn_dictionary` writes the JSON the solver parity test reads.
- DY ingestion accepts CIM100 and CIM16-namespace Dynamics files. An exciter, governor, or stabilizer follows its association chain to the equipment mRID. A class with a 1:1 PSS/E equivalent is stored under that `model_type` with `source_dy=1`. A class without that equivalent keeps the CIM name and `psse_equiv=0`.
- Machine rows fill nullable `classical_params` (`H`, `D`, `xd_prime`, `mbase_mva`).
- `convert --dy-extension-map` reads a JSON vendor map. The map is process-global for that conversion.

## Converter 0.7.4 — RPF v0.14.4 converter ends, branch-end shunts, load ride-through (2026-09-22)

### Converter release: Crate version 0.7.4 (raptrix-cim-arrow) / 0.7.4 (raptrix-cim-rs) | Arrow schema v0.14.4

Writers emit **v0.14.4**. Readers accept **`v0.14.4` / `0.14.4` only**. `dc_lines_2w` stays 15 columns. New root table `dc_converters` (always emitted; zero rows when a case has no terminals) carries per-end bridge count, commutating kV, ratio, tap, stored commutating reactance and angles, `is_meter_end`, and nullable VSC carriage. `is_meter_end` does not move `p_setpoint_mw`. `branches` gains nullable `g_from` / `b_from` / `g_to` / `b_to`. `computational_load_profiles` gains `frequency_transfer_curve`, `ride_through_requirement`, and restore fraction / time on `reconnection_params`. CIM leaves branch-end shunts and the new load fields null, and writes a zero-row converter table. See `docs/dc-and-shunt-ends-0.14.4.md`.

## Converter 0.7.3 — RPF v0.14.3 switched-shunt control (2026-09-09)

### Converter release: Crate version 0.7.3 (raptrix-cim-arrow) / 0.7.3 (raptrix-cim-rs) | Arrow schema v0.14.3

**Compatibility extension.** Writers emit **v0.14.3**. Readers accept **v0.14.3** and retain v0.14.2 / v0.14.1 / v0.14.0 / v0.13.x. Trailing nullable `shunt_control_mode` (`locked` / `discrete_voltage` / `continuous_voltage`) and `regulated_bus_id` (null = local) on `switched_shunts`. CIM converters leave them null. MODSW 0/1/2 → tokens; any other code → null + `unknown_modsw`. Do not conflate with file-level `default_shunt_control_mode`. `shunt_control_mode` is not `branches.control_mode` or `tap_control_mode`.

- Pin `arrow` / `parquet` to **59.3**.

## Converter 0.7.2 — RPF v0.14.2 transformer tap / PST control (2026-08-19)

### Converter release: Crate version 0.7.2 (raptrix-cim-arrow) / 0.7.2 (raptrix-cim-rs) | Arrow schema v0.14.2

**Compatibility extension.** Writers emit **v0.14.2**. Readers accept **v0.14.2** and retain v0.14.1 / v0.14.0 / v0.13.x. Trailing nullable `tap_min` / `tap_max` / `tap_limit_unit` / `n_positions` / `tap_step` / `tap_control_mode` / `regulated_bus_id` / `operation_time_min` on `transformers_2w` and `transformers_3w`. 3W = H winding / COD1 only. CIM converters leave them null. COD 0 / incomplete grid → all eight null. `tap_control_mode` is RAW COD and is not `branches.control_mode`. On-wire unit authority is `tap_limit_unit` (`ratio` / `degrees`); readers do not re-derive it from COD. Do not infer a step from a static tap. Canonical helpers: `usable_tap_control` / `normalize_tap_control`.

## Converter 0.7.1 — RPF v0.14.1 facility membership (2026-08-19)

### Converter release: Crate version 0.7.1 (raptrix-cim-arrow) / 0.7.1 (raptrix-cim-rs) | Arrow schema v0.14.1

**Compatibility extension.** Writers emit **v0.14.1**. Readers accept **`v0.14.1` / `0.14.1` and retain `v0.14.0` / `0.14.0` / `v0.13.1` / `0.13.1` / `v0.13.0` / `0.13.0`**. No re-export required for older files.

### Added

- Trailing nullable `is_secured` / `is_bes` / `is_bps` / `is_bptf` on `branches`, `transformers_2w`, `transformers_3w`, and `multi_section_lines`.
- Tri-state: `null` = unknown, `true` = on the list, `false` = explicitly not.
- `raptrix-cim-arrow::facility_membership` — stamp by stable identity (`mrid`, `branch_id`, `line_id`, terminals+ckt). **Never** a vector index.
- Multi-section inheritance helper: section non-null wins; else parent line; else unknown.
- `enhance` spec key `facility_membership` for overlay authoring. CIM converters leave flags null.

## Converter 0.7.0 — RPF v0.14.0 funnel portability (2026-08-16)

### Converter release: Crate version 0.7.0 (raptrix-cim-arrow) / 0.7.0 (raptrix-cim-rs) | Arrow schema v0.14.0

**Additive MINOR.** Writers emit **v0.14.0**. Readers accept **`v0.14.0` / `0.14.0` and retain `v0.13.1` / `0.13.1` / `v0.13.0` / `0.13.0`**. Pre-0.13 files remain rejected. 0.13.x files do not need re-export.

### Added

- Trailing nullable `contingencies.tpl_category` (`P1`…`P7` / `unspecified`) and `contingencies.reserved`.
- Optional `contingency_sequences` table + `raptrix.features.contingency_sequences` for portable N-1-1 pairs.
- Authoring builder/validator `raptrix-cim-arrow::contingency_sequences`.
- Canonical element token `gen_trip` with `generator_trip` reader alias (normalized on write).
- Synthetic public fixture `tests/data/fixtures/v014_funnel_demo.rpf` (all new columns populated; no CEII).
- ADR 0002 (`docs/adr/0002-rpf-v014-funnel-portability.md`).

### Changed

- Documented generator identity: PK is `generators.generator_id`; string labels prefer `mrid`.
- Documented analysis-only ownership of the six v0.9 contingency outcome columns.
- ADR 0001: `tripped_elements` is the reserved simultaneous set; protection `sequence` is not P3/P6.

### Added (prior unreleased authoring work, now in 0.7.0)

- `raptrix-cim-arrow::dynamics` — full authoring builder/validator for `dynamics_models`
  (`build_dynamics_models_batch`, `validate_dynamics_models_batch`) supporting real
  `classical_params`/`perc1_params` structs and an open `params` map, not only the
  PSS/E-converter stub path. Stable identity is `(bus_id, gen_id)`.
- `raptrix-cim-arrow::contingencies` — full authoring builder/validator for `contingencies`
  (`build_contingencies_batch`, `validate_contingencies_batch`) supporting compound elements
  (`branch_outage`, `gen_trip` / `generator_trip` alias, `load_shed`, and an open vocabulary for
  `shunt_switch`/`split_bus`/`protection_event`/producer-specific tokens) with FK-aware,
  non-fatal validation warnings via `ContingencyFkContext`.
- Re-exported at the crate root as `build_dynamics_models_batch_full` /
  `build_contingencies_batch_full` / `validate_contingencies_batch_full` to avoid ambiguity
  with the pre-existing `raptrix-cim-rs` PSS/E-converter stub builders of the same short name.
- `read_dynamics_models_batch` and `read_contingencies_batch` — decode a `RecordBatch` back
  into `DynamicsModelRow`/`ContingencyRow` domain values (inverse of the builders above), so
  authoring tools can merge keyed add/update/delete patches into an existing large table
  instead of resending every row on every edit.
  Both are re-exported at the crate root.

### Changed

- `raptrix-cim-rs::enhance` (`build_dynamics_models_batch_from_spec`) and
  `raptrix-cim-rs::rpf_writer` (`build_contingencies_batch`, `build_dynamics_models_batch`)
  now delegate to the shared `raptrix-cim-arrow` authoring builders instead of maintaining
  private duplicate Arrow-builder logic. No wire-format or behavior change; covered by the
  existing `enhance::tests` and `rpf_writer::tests` suites plus 11 new unit tests.

### Fixed

- `read_rpf_tables` no longer rejects real-world v0.13.1 exports whose nested
  `computational_load_profiles` list/struct columns (e.g. an unset categorical field inside
  `voltage_transfer_curve` elements) contain an all-null, zero-length dictionary values array.
  `arrow-rs`'s strict `DictionaryArray` bounds check flags this as `Value at position N out of
  bounds: 0 (should be in [0, -1])`, even though every referencing slot is null-masked and the
  Arrow columnar spec explicitly leaves null-slot content undefined. The existing
  `skip_buffer_validation` retry (previously scoped only to the "Found unmasked nulls for
  non-nullable" padded-row case) now also covers this `[0, -1]` signature — which can only occur
  for a genuinely empty dictionary, so it can never mask a real out-of-range key into a populated
  dictionary. Verified against large external v0.13.1 exports that previously failed to read.
- Added `raptrix-cim-arrow/examples/read_rpf.rs`, a small diagnostic CLI
  (`cargo run -p raptrix-cim-arrow --example read_rpf -- <path.rpf>`) that reports per-table row/
  column counts or a full error chain, for triaging exactly this class of real-world file issue.

## Converter 0.6.2 — RPF v0.13.1 facility transfer curves (2026-08-03)

### Converter release: Crate version 0.6.2 (raptrix-cim-arrow) / 0.6.2 (raptrix-cim-rs) | Arrow schema v0.13.1

**Additive compatibility extension** of the v0.13.0 clean cut. Writers emit **v0.13.1**. Readers accept **`v0.13.1` / `0.13.1` and `v0.13.0` / `0.13.0`**. Pre-0.13 files remain rejected.

This is an explicit **compatibility-extension exception** to the usual rule that additive optional columns require a MINOR (`0.14.0`) bump: the wire change is trailing-nullable only, and dual-read of `0.13.0` is retained. See `docs/schema-contract.md` and `docs/V0131_VOLTAGE_TRANSFER_CURVE_RESEARCH.md`.

### Added (trailing on `computational_load_profiles`)

- `voltage_transfer_curve` — `List<Struct{v_pu, t_ms, polarity, action, mw_fraction?, load_class?}>`
- `disturbance_counter` — nullable struct (3-strike / rolling window)
- `reconnection_params` — typed reconnection (opaque `reconnection_criteria` retained)
- `voltage_measurement` — basis / `Tv` filter / location / hysteresis
- `protection_settings_provenance` — `site_verified` | `oem_default` | `study_assumption`

### Docs

- `docs/V0131_VOLTAGE_TRANSFER_CURVE_RESEARCH.md` — field validation matrix and full PERC1 cross-walk.

### Notes

- Existing scalar `transfer_to_backup_threshold_pu` / `transfer_delay_ms` and opaque maps are **not** removed.
- `perc1_params` children are **not** mutated (future full PERC1 uses a sibling field/model).

## Converter 0.6.1 — `enhance` CLI subcommand (2026-07-30)

### Converter release: Crate version 0.6.1 (raptrix-cim-arrow) / 0.6.1 (raptrix-cim-rs) | Arrow schema v0.13.0

### Added

- **`raptrix-cim-arrow::computational_load`**: typed profile rows, `build_computational_load_profiles_batch`, `patch_metadata_computational_load_mode`, and `validate_computational_load_profiles_batch` (exactly one of bus/load id, priority 1–5, percentiles 0–100, closed facility_class). Used by Raptrix Studio desktop authoring.
- **`raptrix-cim-rs enhance --input CASE.rpf --spec enhance.json --output CASE_enhanced.rpf`** (new `raptrix_cim_rs::enhance` module): pure-authoring patch of an existing v0.13.0 `.rpf`. Applies a small JSON spec that can add/replace `computational_load_profiles` rows and optionally `dynamics_models` rows (including `classical_params`); sets `metadata.computational_load_mode = true` automatically once resolved CLP rows are non-empty (spec may override); preserves every other table (buses, branches, generators, contingencies, node-breaker/diagram/FACTS/RAS extensions, etc.) byte-for-byte. Invents no schema — built entirely on `read_rpf_tables`, `build_computational_load_profiles_batch`, `patch_metadata_computational_load_mode`, and `write_root_rpf_with_metadata`.
- **`enhance` `load_overrides`**: optional top-level JSON array to scale (`scale_p`/`scale_q`) and/or set absolute (`p_mw`/`q_mw`) load at campus buses for data-center demo authoring. Converts MW via `metadata.base_mva` (default 100); scale applies first then absolute wins; ZIP I/Y scaled proportionally or cleared on absolute set; creates a minimal `loads` row (`id=DC1`) when the bus has none and `p_mw` is provided. Patches the `loads` table only (core derives bus `p_sched` from loads on parse).

## Converter 0.6.0 — RPF v0.13.0 clean-cut contract (2026-07-29)

### Converter release: Crate version 0.6.0 (raptrix-cim-arrow) / 0.6.0 (raptrix-cim-rs) | Arrow schema v0.13.0

**Breaking clean cut.** Writers emit only **v0.13.0**. Readers accept **only** `v0.13.0` / `0.13.0`. No dual-read of pre-0.13 files; no upgrade CLI.

#### Wire changes

- **Remove** required `metadata.psse_version`.
- **Add** optional provenance: `source_format`, `source_format_version`, `source_identity_scheme`.
- **Rename** `original_sentinel_case_id` → `baseline_source_case_id`.
- **Timestamps**: `timestamp_utc`, `snapshot_timestamp_utc`, `sal_enhancement_timestamp`, `scenario_context.created_timestamp_utc` → Arrow `Timestamp(us, UTC)`.
- **`buses.type`**: Dictionary tokens `PQ` | `PV` | `Slack` (not Int8 1/2/3).
- **`buses_solved.bus_type_solved`**: same dictionary tokens (nullable).
- **`generators.controlled_bus_id`**: nullable; **null = local regulation** (no `0` sentinel).
- **Optional `mrid`** on `loads`, `fixed_shunts`, `switched_shunts`.
- **`dynamics_models.classical_params`**: nullable struct `{H, D, xd_prime, mbase_mva}`.
- **`computational_load_profiles`**: large-load candidate columns (`priority`, `trip_study_percentiles` as **0–100 percentage points**, `common_mode_group`, facility fields, ride-through maps, etc.). Null/empty percentiles mean no auto-generated percentiles from the case file.
- File metadata `rpf.identity.model = hybrid_solver_flat_v1` on CIM exports.
- Units: intentional hybrid retained (network PU; generators MW/MVAr; CL profile MW physical).

#### Docs

- See `docs/schema-contract.md` (v0.13.0) and `MIGRATION.md`.

## Converter 0.5.7 — RPF v0.12.5 bus GIS + patch-based re-export (2026-07-16)

### Converter release: Crate version 0.5.7 (raptrix-cim-arrow) / 0.5.7 (raptrix-cim-rs) | Arrow schema v0.12.5

### Added

- **Nullable trailing `buses.latitude` / `buses.longitude`** (`Float64`, WGS84 degrees) for operator-oriented relative layout.
- **CIM GeographicalLocation (GL) ingest**: `--gl` / auto-detect `_GL`; `Location` + `PositionPoint` parsed and resolved to buses.
- **ACLineSegment endpoint → bus mapping**: first/last route vertices assign to from/to buses via Terminal sequence 1/2; multiple contributions averaged.
- Direct Location attach to `TopologicalNode` / `ConnectivityNode` bus keys still supported when present.
- **EQBD (Equipment Boundary) ingest**: `--eqbd` / auto-detect `_EQBD` merges boundary `BaseVoltage` definitions required by many ENTSO-E CAS Merged cases (SmallGrid, FullGrid, MiniGrid, Svedala).
- **SSH schedule merge**: SSH `SynchronousMachine` / `EnergyConsumer` operating-point P/Q and `Equipment.inService` overlay EQ identity (field-level merge). CGMES load-sign `RotatingMachine.p/q` converted to RPF generator-sign. Matrix always includes SSH when present.
- **Patch-based re-export** (`raptrix_cim_arrow::apply_rpf_patch`, C ABI `apply_rpf_patch_c`): merges solver-owned tables from a patch file onto a source `.rpf` so converter-owned tables (GIS, contingencies, RAS/SPS, diagrams, and unknown future tables) survive a solve → re-export cycle. Buffer-reuse passthrough for untouched tables; `metadata` merged column-wise (patch non-null wins); solver file-level metadata keys overlay the source.
- **Table ownership contract** (`table_ownership`, `is_solver_root_metadata_key`): classifies every root table as converter-owned, solver-owned, or shared. Unknown tables default to converter-owned passthrough so older solvers cannot drop newer file richness. See `docs/schema-contract.md` § Table Ownership.

### Changed

- **`SUPPORTED_RPF_VERSIONS`** accepts **`v0.12.5`** / **`0.12.5`** and retains **`v0.12.4`**–**`v0.12.1`**.
- `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` advanced to v0.12.5.
- Regression matrix includes GL companions when present (not gated behind `--include-ssh-dy`).

### Compatibility

- **No re-export required for readers.** v0.12.4 bus tables remain readable; absent geo columns are null-padded.
- Populated coordinates require re-export with a GL profile on cases that carry GeographicalLocation data (e.g. SmallGrid).
- Patch-based re-export is additive: existing single-shot `write_root_rpf*` writers are unchanged.

## Converter 0.5.6 — RPF v0.12.4 solved-snapshot read support (2026-07-02)

### Converter release: Crate version 0.5.6 (raptrix-cim-arrow) / 0.5.6 (raptrix-cim-rs) | Arrow schema v0.12.4

### Added

- **Optional solved-state table `q_limits_solved`** (per-bus reactive-limit targets recorded by the solver; 2 columns).
- **Optional table `feasibility_certificate_buses`** (post-solve feasibility/complementarity certificate audit rows; 7 columns).
- **Read-compatibility dialects** for four tables as emitted by current solved-snapshot exports: `multi_section_lines`, `dc_lines_2w`, `switched_shunt_banks`, and `generators_solved`. Readers accept both the canonical layout and the documented snapshot dialect (matched by field names); writers in this crate always emit the canonical layout. See `docs/schema-contract.md`.
- **`METADATA_KEY_FEATURE_FEASIBILITY_CERTIFICATE`** constant (`raptrix.features.feasibility_certificate`) marking files that carry the `feasibility_certificate_buses` table.

### Changed

- **`SUPPORTED_RPF_VERSIONS`** now accepts **`v0.12.4`** / **`0.12.4`** and retains **`v0.12.3`** / **`0.12.3`**, **`v0.12.2`** / **`0.12.2`**, and **`v0.12.1`** / **`0.12.1`** for backward reads.
- `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` bumped to v0.12.4.
- **Root schema validation is now name-based.** Generic readers require every canonical table to be present as a root column but no longer require a fixed column order; conforming writers may append optional/extension tables in any order after their required set.
- **Tolerant nested-type comparison on read.** List/map item field names (`item` vs `element`) and nested-field nullability differences between conforming writer implementations no longer fail validation. Top-level field names and value types are still enforced.
- **Pad-row encoding accepted on read.** Files whose root struct columns are padded to a common row count (with real row counts in `rpf.rows.*`) are read correctly even when pad rows carry unmasked nulls in non-nullable child arrays; pad rows are always trimmed before table batches are returned.
- **Case-health inspection tolerates dialect `generators_solved` tables.** The `pv_to_pq` per-generator metric is reported as unavailable (rather than failing the whole inspection) when the column is absent from a snapshot-dialect table.

### Compatibility

- **No re-export required.** v0.12.3 and earlier supported files remain readable. v0.12.4 solved-snapshot files may omit the trailing nullable `metadata` provenance columns introduced in v0.12.3; readers null-pad absent fields, reconstructing the canonical 45-column `metadata` shape.
- Validated the read path against current solved-snapshot fixtures.

## Converter 0.5.5 — RPF v0.12.3 baseline provenance (2026-06-17)

### Converter release: Crate version 0.5.5 (raptrix-cim-arrow) / 0.5.5 (raptrix-cim-rs) | Arrow schema v0.12.3

### Added

- **baseline provenance** on `metadata`: ten nullable trailing columns (`original_sentinel_case_id`, `original_model_version`, `target_baseline_version`, `is_sal_enhanced`, `sal_enhancement_timestamp`, `cim_model_version_used`, `planning_ready`, `upgrade_summary`, `convergence_time_ms`, `convergence_iterations`).
- **Change tracking** on optional `topology_changes`: nullable `change_source` and `applied_phase` dictionary columns (`Dictionary<Int32, Utf8>`).

### Changed

- **`SUPPORTED_RPF_VERSIONS`** now accepts **`v0.12.3`** / **`0.12.3`** and retains **`v0.12.2`** / **`0.12.2`** and **`v0.12.1`** / **`0.12.1`** for backward reads.
- `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` bumped to v0.12.3.

### Compatibility

- **No re-export required.** v0.12.2 files remain readable; readers null-pad missing baseline provenance metadata and topology_changes columns. Standard CIM exports leave new fields null.

## Converter 0.5.4 — RPF v0.12.2 stable mrid columns (2026-06-15)

### Converter release: Crate version 0.5.4 (raptrix-cim-arrow) / 0.5.4 (raptrix-cim-rs) | Arrow schema v0.12.2

### Added

- **Nullable `mrid` column** on `branches`, `generators`, `transformers_2w`, and `transformers_3w` for stable CIM-compatible equipment identifiers.
- **Schema metadata key `rpf.mrid_support = v1`** for introspection by downstream readers.
- **CIM importer population**: `ACLineSegment`, `SynchronousMachine`, and `PowerTransformer` mRIDs are written on export; star-expanded 3W legs receive deterministic `{mrid}_H` / `_M` / `_L` suffixes.

### Changed

- **`SUPPORTED_RPF_VERSIONS`** now accepts **`v0.12.2`** / **`0.12.2`** and retains **`v0.12.1`** / **`0.12.1`** for backward reads.
- `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` bumped to v0.12.2.

### Compatibility

- **No re-export required.** v0.12.1 files remain readable; new `mrid` columns are absent (null) in legacy files. New exports populate `mrid` from CIM source data.
- **Downstream guidance**: New `mrid` columns provide stable CIM-compatible identifiers. Downstream tools should prefer `mrid` for equipment_id mapping.

## Converter 0.5.3 — RPF v0.12.1 unified optional tables (2026-06-10)

### Converter release: Crate version 0.5.3 (raptrix-cim-arrow) / 0.5.3 (raptrix-cim-rs) | Arrow schema v0.12.1

### Added

- **Optional root table `contingency_island_analysis`** for contingency topology filter audit rows (enabled via `RootWriteOptions.include_contingency_island_analysis`; file metadata `raptrix.features.contingency_island_analysis=true` when present).
- **Unified v0.12.1 contract** merging public v0.12.0 `remedial_action_schemes` with the contingency island audit table.

### Changed

- **`SUPPORTED_RPF_VERSIONS`** now accepts only **`v0.12.1`** / **`0.12.1`**. Prior contract files must be re-emitted.
- `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` bumped to v0.12.1.
- Public README and schema-contract docs updated for marketing-safe, schema-focused language.

### Compatibility

- **Re-export required.** v0.12.0 and earlier RPF files are rejected by the version gate.

## Converter 0.5.2 — public safety and RealGrid kV fixes (2026-06-08)

### Converter release: Crate version 0.5.2 (raptrix-cim-arrow) / 0.5.2 (raptrix-cim-rs) | Arrow schema v0.12.0

### Fixed

- **RealGrid / TP BaseVoltage ingestion**: parse `TopologicalNode.BaseVoltage` and TP-profile `BaseVoltage` references so topological bus keys receive required `nominal_kv` on ENTSO-E RealGrid cases.
- **Bus kV fallback**: connectivity-node and topological-node fallback paths now inherit mapped topological `BaseVoltage` when terminal equipment inference is unavailable.

### Changed

- **Public-facing docs sanitized** for open-repo safety: README marketing tone, ADR-0001 closed-product wording, RAS/SPS public summary (replacing internal placeholder), and generalized case-health calibration references (no utility-specific case names in public docs).

### Compatibility

- **No schema contract change.** Arrow schema remains **v0.12.0**; this is a converter patch release only.

## v0.12.0 — converter 0.5.0 (2026-06-08)

### Converter release: Crate version 0.5.0 (raptrix-cim-arrow) / 0.5.0 (raptrix-cim-rs) | Arrow schema v0.12.0

### Added

- **Optional canonical root table `remedial_action_schemes`** for executable RAS/SPS interchange with arming/trigger conditions, sequenced actions, and action-target sets in a single schema.
- **File metadata keys**: `raptrix.features.remedial_action_schemes` and `rpf.ras.schema_mode` (`canonical_v12` when emitted).
- **Validation checks** in `validate_rpf_file()` for non-null required columns in canonical RAS rows (`ras_id`, `enabled`, `trigger_conditions`, `sequence_steps`, `data_confidence`).

### Changed

- **Single-model write policy for RAS**: v0.12 designates `remedial_action_schemes` as the authoritative schema for new RAS writes.
- **v0.11 legacy policy clarified**: `protection_contingencies` and `topology_changes` remain supported for backward reads/migration but are deprecated for new RAS writes.
- **`SUPPORTED_RPF_VERSIONS`** now accepts **`v0.12.0`** / **`0.12.0`** and retains **`v0.11.0`** / **`0.11.0`** and **`v0.10.0`** / **`0.10.0`**.
- `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` bumped to v0.12.0.

### Compatibility

- **Backward-compatible with v0.11.0 and v0.10.0 files.** Required table set/order remains unchanged.
- **Public safety**: all new RAS examples and tests in this repository must be synthetic demonstration data only (no CEII).

## v0.11.0 — converter 0.5.0 (2026-05-28)

### Converter release: Crate version 0.5.0 (raptrix-cim-arrow) / 0.5.0 (raptrix-cim-rs) | Arrow schema v0.11.0

### Added

- **Optional root table `protection_contingencies`**: protection-driven contingencies using a layered model — a logical protection-group baseline (`tripped_elements` reusing the `contingencies.elements` struct shape, `scheme_type`, `data_confidence`) plus optional breaker-level refinement (`breaker_ids`). Keyed to `contingencies.contingency_id`. Emitted when `RootWriteOptions.include_protection_contingencies` is enabled.
- **Optional root table `topology_changes`**: declared (and, in future, solved) post-event topology deltas (`change_type`, `affected_bus_ids`, `resulting_islands`, `provenance`). Emitted when `RootWriteOptions.include_topology_changes` is enabled (requires `include_protection_contingencies`).
- **File metadata keys**: `raptrix.features.protection_contingencies`, `raptrix.features.topology_changes`, and `rpf.protection.fidelity` (`logical` | `breaker_level` | `mixed`, defaulting to `logical`).
- **`contingencies.elements.element_type` token `protection_event`** (doc-level; wire type unchanged) to mark contingencies whose protection detail lives in `protection_contingencies`.
- **Referential-integrity check** in `validate_rpf_file()`: every non-null `protection_contingencies.topology_change_id` must resolve to a `topology_changes.topology_change_id`.
- Design and cross-repo consumption contract: `docs/adr/0001-protection-informed-contingencies.md`.

### Changed

- **`SUPPORTED_RPF_VERSIONS`** now accepts **`v0.11.0`** / **`0.11.0`** and retains **`v0.10.0`** / **`0.10.0`** for backward-compatible reads. `RPF_VERSION` / `SCHEMA_VERSION` / `BRANDING` bumped to v0.11.0.

### Compatibility

- **Fully backward compatible with v0.10.0 files.** All changes are additive optional tables and optional metadata keys; no required table or column shape changes. Files with neither optional table are byte-compatible with v0.10.0, and v0.10.0 readers ignore the new trailing root columns.

## v0.10.0 — converter 0.4.1 (2026-05-27)

### Converter release: Crate version 0.4.1 (raptrix-cim-arrow) / 0.4.1 (raptrix-cim-rs) | Arrow schema v0.10.0

### Added

- **RPF case health inspector** (`inspect_rpf_case`, `inspect_rpf_file`, `format_health_report`): read-only, deterministic grading from canonical tables and existing `rpf.*` metadata. CLI: `raptrix-cim-rs view --input case.rpf --health`.
- **C ABI for case health** (`raptrix_cim_arrow` cdylib): `inspect_rpf_file_c`, `inspect_rpf_file_c_json`, `free_rpf_case_health_ffi`, `free_rpf_case_health_json`, `rpf_case_health_last_error`. Stable header at `raptrix-cim-arrow/include/raptrix_cim_arrow_health.h`.

### Compatibility

- Arrow schema **v0.10.0** unchanged — no table or metadata-key changes. Existing `.rpf` files remain valid.

## v0.10.0 (2026-05-10)

### Converter release: Crate version 0.4.0 (raptrix-cim-arrow) / 0.4.0 (raptrix-cim-rs) | Arrow schema v0.10.0

### Added

- **`metadata.computational_load_mode`** (Boolean, nullable): signals computational-load interchange mode; downstream tools apply runtime validation when set.
- **Optional root table `computational_load_profiles`**: per-row profiles with `seasonal_envelope` as `List<Struct{ season: Utf8, min_mw: Float32, max_mw: Float32, pf: Float32 }>`, `buildout_schedule` as `List<Struct{ year: Int32, mw: Float32 }>`, ramp and IT/UPS/PCC/onsite BESS fields, and `facility_use_case_percent` map. Emitted when `RootWriteOptions.include_computational_load_profiles` is enabled.
- **`dynamics_models.perc1_params`**: nullable struct with named PERC1 baseline fields for typed Arrow/C++ consumers.

### Changed

- **`SUPPORTED_RPF_VERSIONS`** now accepts only **`v0.10.0`** / **`0.10.0`**. Older RPF files must be re-emitted through a v0.10.0-capable writer.

## v0.9.6 (2026-05-08)

### Converter release: Crate version 0.3.5 (raptrix-cim-arrow) / 0.3.5 (raptrix-cim-rs) | Arrow schema v0.9.6

### Added

- **`solved_state_presence = "seed_only"`** (v0.9.6+): new vocabulary value for the required `rpf.solved_state_presence` metadata key and `metadata.solved_state_presence` column. Marks warm-start initial conditions copied from the source case (e.g., PSS/E RAW VM/VA) into a populated `buses_solved` table without claiming a true post-solve snapshot. Solver provenance fields (`solver_version`, `solver_iterations`, `solver_accuracy`, `solver_mode`) MUST remain null in this mode. Enables warm-start parity between RAW and RPF ingestion paths for solver consumers.
- **`SolvedStatePresence::SeedOnly`** Rust API: corresponding writer-side enum variant in `raptrix-cim-rs`. `validate_case_mode_consistency` permits the combination `case_mode = warm_start_planning` + `solved_state_presence = seed_only` and rejects `seed_only` with `flat_start_planning` or `solved_snapshot`.

### Changed

- Branding and `RPF_VERSION` / `SCHEMA_VERSION` bumped to **v0.9.6**. `SUPPORTED_RPF_VERSIONS` now includes `v0.9.6` / `0.9.6` while retaining **v0.9.5**, **v0.9.4**, and **v0.9.3** aliases for read compatibility.
- `buses_solved` table schema docstring updated: emission is now allowed under `case_mode = warm_start_planning` + `solved_state_presence = seed_only` in addition to `solved_snapshot`. No column-shape changes.

### Compatibility

- **Full backward compatibility with v0.9.5 files.** No table or column shape changes. Readers built against the v0.9.5 schema can ingest v0.9.6 files unchanged; the `seed_only` presence value passes through as a metadata string and the importer's existing `buses_solved` seeding path uses it directly.

## v0.9.5 (2026-05-04)

### Converter release: Crate version 0.3.4 (raptrix-cim-arrow) / 0.3.4 (raptrix-cim-rs) | Arrow schema v0.9.5

### Added

- **`generators.controlled_bus_id`** (Int32, required, trailing column): denormalized remote voltage regulation target — faithful interchange for PSS/E **IREG** and CIM **RegulatingControl** (terminal / TopologicalNode resolved to the same dense `bus_id` space as `generators.bus_id`). Values **`0` or `bus_id`** mean local regulation at the machine bus; any other positive `bus_id` identifies the remote bus whose voltage is held. Closes the gap between solver-side IREG support and the public columnar contract for 2026-era grids (IBRs, multi-terminal HVDC, Smart Valves).
- **`metadata.default_shunt_control_mode`** (Dictionary\<Int32, Utf8\>, nullable) and file-level **`rpf.default_shunt_control_mode`**: optional declarative default for shunt control (`planning_full` \| `real_time_hot_start` \| `real_time_frozen`). When present, downstream solvers can default to this shunt mode for zero-config **planning ↔ real-time** handoff. Planning exports from `raptrix-cim-rs` stamp `planning_full` by default; solved snapshots omit the key unless explicitly provided via `WriteOptions.default_shunt_control_mode`.

### Changed

- Branding and `RPF_VERSION` / `SCHEMA_VERSION` bumped to **v0.9.5**. `SUPPORTED_RPF_VERSIONS` now includes `v0.9.5` / `0.9.5` while retaining **v0.9.4** and **v0.9.3** aliases for read compatibility.

### Compatibility

- **Full backward compatibility with v0.9.4 files.** Twenty-four-column `generators` tables (without `controlled_bus_id`) continue to load; the missing field is synthesized as **`0`** (local regulation) in `read_rpf_tables` — same semantics as optional short-struct handling (“zero-copy, zero allocation” padding to canonical width). Older `metadata` rows without `default_shunt_control_mode` remain valid; the column is nullable and omitted rows read as null.

## [Schema Contract 0.9.3] - 2026-04-30

### Converter release: Crate version 0.3.3 (raptrix-cim-arrow) / 0.3.3 (raptrix-cim-rs) | Arrow schema v0.9.3

### Changed

- `buses.nominal_kv`, `branches.from_nominal_kv`/`to_nominal_kv`, `transformers_2w.from_nominal_kv`/`to_nominal_kv`, and `transformers_3w.nominal_kv_h`/`nominal_kv_m`/`nominal_kv_l` are now required non-null `Float64`.
- Writer contract now fails fast on missing BaseVoltage/BASKV or non-positive nominal-kV values; null emission for these columns is no longer allowed.
- Branding/schema constants bumped to v0.9.3 and `SUPPORTED_RPF_VERSIONS` is now strict to `v0.9.3` / `0.9.3`.

### Added

- CLI migration convenience alias: `raptrix-cim-rs migrate-0.9.2-to-0.9.3 ...` for one-line re-ingest with strict v0.9.3 enforcement.
- Negative tests for missing and non-positive nominal-kV contract violations.

### Breaking change note

- v0.9.3 is a strict contract break from v0.9.2 for nominal-kV nullability/validation. Any file with null or non-positive values in required nominal-kV columns is rejected.

## [Schema Contract 0.8.4] - 2026-04-07

## [Schema Contract 0.8.5] - 2026-04-09

## [Schema Contract 0.8.6] - 2026-04-13

## [Schema Contract 0.8.7] - 2026-04-17

## [Schema Contract 0.8.8] - 2026-04-19

## [Schema Contract 0.8.9] - 2026-04-19

## [Schema Contract 0.9.0] - 2026-04-23

## [Schema Contract 0.9.1] - 2026-04-24

## [Schema Contract 0.9.2] - 2026-04-29

### Converter release: Crate version 0.3.2 (raptrix-cim-arrow) / 0.3.2 (raptrix-cim-rs) | Arrow schema v0.9.2

### Added

- `generators` table now includes required `q_sched_mvar` (Float64) as the per-generator scheduled reactive-power field.
- `q_sched_mvar` is emitted by the writer from `RotatingMachine.q` when present and defaults to `0.0` when source payload omits the field.

### Changed

- Branding/schema constants bumped to v0.9.2.
- `SUPPORTED_RPF_VERSIONS` now includes v0.9.2 (`"v0.9.2"`, `"0.9.2"`) while retaining v0.9.1 and v0.9.0.
- Reader-side contract strictness now treats `generators.q_sched_mvar` as required via non-nullable schema validation.

### Converter release: Crate version 0.3.1 (raptrix-cim-arrow) / 0.3.1 (raptrix-cim-rs) | Arrow schema v0.9.1

### Added

- `loads` table: 4 new nullable ZIP-fidelity columns appended after `q_pu`:
  - `p_i_pu` (Float64, nullable) - constant-current active component (per-unit on system base)
  - `q_i_pu` (Float64, nullable) - constant-current reactive component (per-unit on system base)
  - `p_y_pu` (Float64, nullable) - constant-admittance active component (per-unit on system base)
  - `q_y_pu` (Float64, nullable) - constant-admittance reactive component (per-unit on system base)

### Changed

- Branding/schema constants bumped to v0.9.1.
- `SUPPORTED_RPF_VERSIONS` now includes v0.9.1 (`"v0.9.1"`, `"0.9.1"`) while retaining v0.9.0 (`"v0.9.0"`, `"0.9.0"`) for backward-compatible reads.
- Existing `loads.p_pu` / `loads.q_pu` semantics remain unchanged as constant-power components.

### Migration note

- v0.9.1 adds optional load-model fidelity fields only; existing files remain valid for additive-compatible readers, and writers may leave the new columns null when ZIP source terms are unavailable.

### Converter release: Crate version 0.3.0 (raptrix-cim-arrow) / 0.3.0 (raptrix-cim-rs) | Arrow schema v0.9.0

### Removed

- `ibr_devices` table permanently removed. IBRs are now modeled exclusively in the unified `generators` table using `is_ibr = true` and `ibr_subtype`. Writers must not emit an `ibr_devices` root column in v0.9.0+ files.

### Added

- `contingencies` table: 6 new nullable operational-outcome columns appended after `elements`:
  - `risk_score` (Float64, nullable)
  - `cleared_by_reserves` (Boolean, nullable)
  - `voltage_collapse_flag` (Boolean, nullable)
  - `recovery_possible` (Boolean, nullable)
  - `recovery_time_min` (Float64, nullable)
  - `greedy_reserve_summary` (Utf8, nullable)
- `metadata` table: 5 new nullable analysis-readiness fields:
  - `hour_ahead_uncertainty_band` (Float64, nullable)
  - `commitment_source` (Utf8, nullable)
  - `solver_q_limit_infeasible_count` (Int32, nullable)
  - `pv_to_pq_switch_count` (Int32, nullable)
  - `real_time_discovery` (Boolean, nullable)
- New optional `scenario_context` table (15 fields) for export context: real-time, hour-ahead advisory, and planning feedback records.
- `case_mode` metadata field now accepts `"hour_ahead_advisory"` in addition to existing values.

### Changed

- Branding/schema constants bumped to v0.9.0.
- `SUPPORTED_RPF_VERSIONS` now only accepts v0.9.0 (`"v0.9.0"`, `"0.9.0"`).
- Canonical table count reduced from 19 to 18.

### Breaking change note

- v0.9.0 is a hard schema break with no backward compatibility to v0.8.9 and earlier.
- v0.8.9 files are rejected at the version gate in `io.rs` even if their `ibr_devices` table was empty.



### Converter release: Crate version 0.2.9 (raptrix-cim-arrow) / 0.2.9 (raptrix-cim-rs) | Arrow schema v0.8.9

### Added

- Breaking `generators` table redesign for hierarchical unit modeling:
  - New identity and hierarchy fields: `generator_id`, `unit_type`, `hierarchy_level`, `parent_generator_id`, `aggregation_count`
  - MW/MVAR-native dispatch fields: `p_sched_mw`, `p_min_mw`, `p_max_mw`, `q_min_mvar`, `q_max_mvar`
  - Ownership/market/extension fields: `owner_id`, `market_resource_id`, `params`
  - Unit classification fields: `is_ibr`, `ibr_subtype`
  - Optional UOL/LOL and ramp-rate fields: `uol_mw`, `lol_mw`, `ramp_rate_up_mw_min`, `ramp_rate_down_mw_min`
- Ownership enrichment:
  - `buses.owner_id` (nullable)
  - `branches.owner_id` (nullable)
  - Extended `owners` table columns: `short_name`, `type`, `params`

### Changed

- Branding/schema constants bumped to v0.8.9.
- `SUPPORTED_RPF_VERSIONS` now only accepts v0.8.9 (`"v0.8.9"`, `"0.8.9"`).
- CIM export now emits rich generator rows with per-unit metadata mapped from source machine payload where available.

### Breaking change note

- v0.8.9 is a hard schema break with no backward compatibility to v0.8.8 and earlier.

### Converter release: Crate version 0.2.8 (raptrix-cim-arrow) / 0.2.8 (raptrix-cim-rs) | Arrow schema v0.8.8

### Added

- New required tables for modern-grid modeling:
  - `multi_section_lines`
  - `dc_lines_2w`
  - `switched_shunt_banks`
  - `ibr_devices`
- New required metadata-row fields:
  - `modern_grid_profile`
  - `has_ibr`
  - `has_smart_valve`
  - `has_multi_terminal_dc`
- New nullable metadata-row fields:
  - `ibr_penetration_pct`
  - `study_purpose`
  - `scenario_tags`
- `branches` additive columns:
  - `parent_line_id`
  - `section_index`

### Release automation

- Added GitHub Actions workflow `.github/workflows/release-binaries.yml` to build
  platform binaries (Windows, Linux, macOS) and publish them to a GitHub Release
  when CI completes and a release/tag is created. To publish release artifacts,
  create an annotated tag (for example `v0.2.8`) and push it to GitHub; the workflow
  will produce and attach platform artifacts to the Release.

### Changed

- Branding/schema constants bumped to v0.8.8.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.8 as current.
- `switched_shunts.b_steps` is now emitted as capacitive-only values; inductive steps are emitted in `switched_shunt_banks`.

### Converter release: Crate version 0.2.7 (raptrix-cim-arrow) / 0.2.7 (raptrix-cim-rs) | Arrow schema v0.8.7

### Added

- **Transformer Representation Contract** — producers and consumers can now negotiate
  how 3-winding transformers are materialized in an RPF file.
  - New required file metadata key `rpf.transformer_representation_mode`:
    - `native_3w` — 3-winding transformers appear in the `transformers_3w` table (default, fully backward-compatible).
    - `expanded` — each 3-winding transformer is star-expanded into three 2-winding legs placed in `transformers_2w`; impedances are converted delta→wye; synthetic star buses receive IDs > 10 000 000.
  - New `METADATA_KEY_TRANSFORMER_REPRESENTATION_MODE` constant promoted to the shared `raptrix-cim-arrow` crate (was previously a `raptrix-psse-rs`-local constant).
  - New `validate_transformer_representation_mode_value(value: &str) -> Result<(), String>` reader helper in `raptrix-cim-arrow::schema`.
  - New `TransformerRepresentationMode` enum in `raptrix-cim-rs` (`Native3W` default, `Expanded`).
  - `WriteOptions.transformer_representation_mode` field (default: `Native3W`).

### Changed

- Branding/schema constants bumped to v0.8.7.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.7 as current.

### Migration note

- Default mode is `native_3w` — no change for existing callers; they automatically receive the new key stamped as `native_3w`.
- Readers consuming files from pre-v0.8.7 producers (key absent) should treat missing key as `native_3w`.
- See MIGRATION.md — *Transformer Representation Contract (v0.8.7)*.


### Added

- Additive FACTS extension on `branches` with new nullable fields:
  - `device_type`, `control_mode`, `control_target_flow_mw`
  - `x_min_pu`, `x_max_pu`
  - `injected_voltage_mag_pu`, `injected_voltage_angle_deg`
  - `facts_params` (Map<String, Float64>)
- New optional `facts_devices` table for device-level FACTS metadata and dynamics linkage.
- New optional `facts_solved` table for solved snapshot replay.
- New optional feature metadata keys:
  - `raptrix.features.facts`
  - `raptrix.features.facts_solved`
  - `rpf.facts_solved_state_presence = actual_solved | not_available`
- Canonical SmartValve token and alias handling in schema helpers:
  - canonical: `smartvalve`
  - accepted read alias: `SV` (case-insensitive)

### Changed

- Branding/schema constants bumped to v0.8.6.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.6 as current.
- Reader reconstruction now tolerates older table shapes missing additive trailing nullable columns (fills nulls), preserving v0.8.3-v0.8.5 compatibility for additive schema growth.

### Migration note

- v0.8.6 adds FACTS/SV fields and optional tables additively; old files still load.
- Writers should emit v0.8.6 when FACTS data exists.

### Converter release: Crate version 0.2.4 (raptrix-cim-arrow) / 0.2.3 (raptrix-cim-rs) | Arrow schema v0.8.5

### Added

**Switched-shunt stable identity and per-bank solved state** — highest-value schema fix from round-trip testing; bus_id-only addressing is ambiguous when multiple banks exist at the same bus.

- `switched_shunts.shunt_id` (dict, nullable, v0.8.5+) — stable per-bank identifier. CIM path: `ShuntCompensator` mRID. PSS/E path: synthesized as `"{bus_id}_shunt_{n}"` (1-indexed). Nullable for backward compatibility; writers must populate when available. Readers must use this field — not `bus_id` alone — to cross-reference into `switched_shunts_solved`.
- New optional solved-state table **`switched_shunts_solved`** (v0.8.5+, emitted only when `case_mode = solved_snapshot` and `solved_shunt_state_presence = actual_solved`):
  - `bus_id` (Int32, non-null) — FK into `switched_shunts`.
  - `shunt_id` (dict, nullable) — FK into `switched_shunts.shunt_id`.
  - `current_step_solved` (Int32, nullable) — energized step index after convergence (1-indexed).
  - `b_pu_solved` (Float64, nullable) — post-solve total susceptance in per-unit.
  - `provenance` (dict, nullable).

**Extended `generators_solved` for first-class round-trip** — promotes to a fully required solved-snapshot table when `case_mode = solved_snapshot`.

- `generators_solved.p_mw` (Float64, nullable, v0.8.5+) — actual real power in MW (`= p_actual_pu × base_mva`); solver-native unit convenience. Always consistent with `p_actual_pu`.
- `generators_solved.q_mvar` (Float64, nullable, v0.8.5+) — actual reactive power in MVAR.
- `generators_solved.status` (Boolean, nullable, v0.8.5+) — in-service status at solve time; distinguishes planning-in-service units excluded by unit commitment from units that genuinely ran.

**Solved angle-reference metadata** — prevents silent reference-frame mismatch when snapshots are re-used.

- `metadata.slack_bus_id_solved` (Int32, nullable, v0.8.5+) — `bus_id` of the angle reference (slack) bus used in the solve.
- `metadata.angle_reference_deg` (Float64, nullable, v0.8.5+) — angle reference in degrees applied at the slack bus; typically 0.0.
- New file-level metadata keys (written only when `solved_state_presence = actual_solved`):
  - `rpf.solver.slack_bus_id`
  - `rpf.solver.angle_reference_deg`

**Solved-shunt provenance metadata** — lets loaders fail fast or warn when a solved snapshot claims solved but lacks full shunt state.

- `metadata.solved_shunt_state_presence` (dict, nullable, v0.8.5+) — `actual_solved | not_available`.
- New file-level metadata key `rpf.solver.solved_shunt_state_presence` (written only when `solved_state_presence = actual_solved`).

**New public Rust types in `rpf_writer`:**

- `SolvedShuntStatePresence` enum (`ActualSolved` | `NotAvailable`).
- `SolverProvenance.slack_bus_id_solved`, `.angle_reference_deg`, `.solved_shunt_state_presence` fields.
- `SwitchedShuntRow.shunt_id` field (CIM mRID populated by CIM exporter).
- `MetadataRow.slack_bus_id_solved`, `.angle_reference_deg`, `.solved_shunt_state_presence` fields.

### Changed

- Branding and version constants bumped to v0.8.5.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.5 as current; v0.8.4 and earlier remain readable.
- Parser checklist updated: `switched_shunts_solved` is required when `solved_shunt_state_presence = actual_solved`; `not_available` triggers a warning not a failure.
- Optional solved-state table ordering now includes `switched_shunts_solved` after `generators_solved` in `solved_state_table_schemas()`.

### Non-negotiable invariants (unchanged from v0.8.4, restated for v0.8.5)

- Flat-start planning must always exist for a valid model.
- Solved-state fields are optional and nullable; exporters must **never** fabricate solved values.
- PV→PQ switching outcome lives only in `generators_solved.pv_to_pq`; must never be back-propagated.
- `generators_solved.status = false` means the solver excluded this unit; it does not imply the unit was out of service in the planning case.
- `switched_shunts_solved` absence with `solved_shunt_state_presence = not_available` is a valid solved snapshot; loaders should warn, not fail.

## [Schema Contract 0.8.4] - 2026-04-07

### Converter release: Crate version 0.2.3 (raptrix-cim-arrow) / 0.2.2 (raptrix-cim-rs) | Arrow schema v0.8.4

### Added

**Strict planning-vs-solved semantics** — root cause fix for cross-converter false / mixed-state data.

- `metadata.case_mode` (dict, **required**, non-null) — explicit case classification:
  - `flat_start_planning` — all bus voltages at 1.0 pu / 0°; no solved-state data.
  - `warm_start_planning` — planning setpoints from a prior solve (warm start); still a planning case.
  - `solved_snapshot` — post-solve snapshot; solved-state tables are expected.
- `metadata.solved_state_presence` (dict, nullable) — per-export provenance tag for solved fields:
  - `actual_solved` — solver ran and produced results.
  - `not_available` — solved data not obtainable on this export path.
  - `not_computed` — no solve has run; planning-only case (default for all CIM exports).
- Solver provenance columns on `metadata` row (all nullable; populated only when `solved_state_presence = actual_solved`):
  - `solver_version` (Utf8) — solver software version string.
  - `solver_iterations` (Int32) — Newton-Raphson iteration count until convergence.
  - `solver_accuracy` (Float64) — final mismatch residual norm.
  - `solver_mode` (dict) — bus control mode after convergence, e.g. `"PV"`, `"PV_to_PQ"`.
- Optional **`buses_solved`** table (v0.8.4+, emitted only when `case_mode = solved_snapshot`):
  - `bus_id` (Int32, non-null) — foreign key into `buses`.
  - `v_mag_pu` (Float64, nullable) — post-solve voltage magnitude in per-unit.
  - `v_ang_deg` (Float64, nullable) — post-solve voltage angle in degrees.
  - `p_inj_pu`, `q_inj_pu` (Float64, nullable) — net injection.
  - `bus_type_solved` (Int8, nullable) — effective bus type after PV→PQ switching.
  - `provenance` (dict, nullable).
- Optional **`generators_solved`** table (v0.8.4+, emitted only when `case_mode = solved_snapshot`):
  - `bus_id`, `id` (non-null) — foreign keys into `generators`.
  - `p_actual_pu`, `q_actual_pu` (Float64, nullable) — post-solve real/reactive output.
  - `pv_to_pq` (Boolean, nullable) — true when this unit's bus switched PV→PQ during solve.
  - `provenance` (dict, nullable).
- New public Rust types in `rpf_writer`:
  - `CaseMode` enum (`FlatStartPlanning` | `WarmStartPlanning` | `SolvedSnapshot`).
  - `SolvedStatePresence` enum (`ActualSolved` | `NotAvailable` | `NotComputed`).
  - `SolverProvenance` struct (all fields optional).
- `WriteOptions.case_mode` and `WriteOptions.solver_provenance` fields.
- New file-level metadata keys: `rpf.case_mode`, `rpf.solved_state_presence`, `rpf.solver.version`, `rpf.solver.iterations`, `rpf.solver.accuracy`, `rpf.solver.mode`.
- `RootWriteOptions.include_solved_state` flag for solver-side RPF assembly.
- `root_rpf_schema_with_options()` helper in `raptrix-cim-arrow::io`.
- `solved_state_table_schemas()` helper in `raptrix-cim-arrow::schema`.

### Changed

- `validate_pre_write_contract` now also calls `validate_planning_fields_finite` — all buses must have finite, positive `v_mag_set` and finite `v_ang_set`, `v_min`, `v_max` before an RPF file is written.
- Exporter fails fast with clear errors on:
  - `case_mode = solved_snapshot` without `solver_provenance` set.
  - `solver_provenance` set on a non-solved (planning) case.
  - Planning fields containing NaN or Inf.
- `metadata.is_planning_case` is now derived from `case_mode` rather than hardcoded `true`.
- Branding and version constants bumped to v0.8.4.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.4 as current.

### Non-negotiable invariants enforced

- Flat-start planning must always exist for a valid model.
- Solved-state fields are optional and nullable; exporters must **never** fabricate solved values.
- PV→PQ switching outcome lives only in `generators_solved.pv_to_pq`; it must never be back-propagated into `generators.p_sched_mw` or any other planning field.
- Contradictory metadata combinations (`case_mode = solved_snapshot` + `solved_state_presence ≠ actual_solved`, or vice-versa) are hard errors.

## [Schema Contract 0.8.3] - 2026-04-06

### Converter release: Crate version 0.2.2 (raptrix-cim-arrow) / 0.2.1 (raptrix-cim-rs) | Arrow schema v0.8.3

### Added

- `switched_shunts.b_init_pu` (Float64, nullable) — authoritative initial susceptance in per-unit.
  - **PSS/E path**: written as `BINIT / base_mva` directly, so mixed-sign inductive/capacitive banks
    round-trip exactly regardless of step ordering (fixes the 1.0 pu deficit at mixed-sign
    switched-shunt buses in the Eastern Interconnect model).
  - **CIM path**: written as `b_steps[current_step - 1]` (the CIM `SvShuntCompensator.sections`
    energised susceptance from the cumulative b_steps array).
  - Nullable so v0.8.2 files remain readable; writers **must** populate this field going forward.
  - Readers should prefer `b_init_pu` over reconstructing from `b_steps + current_step` when present.

### Changed

- Branding and version constants bumped to v0.8.3.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.3 as current.

## [Schema Contract 0.8.2] - 2026-04-05
### Converter release: Crate version 0.2.1 | Arrow schema v0.8.2

### ⚠️ BREAKING CHANGE

- `buses.bus_uuid` is now required (non-null).
- `metadata` now includes required case identity and validation fields:
  - `source_case_id`
  - `snapshot_timestamp_utc`
  - `case_fingerprint`
  - `validation_mode`

### Added

- Required root metadata keys:
  - `rpf.case_fingerprint`
  - `rpf.validation_mode`
- Deterministic case fingerprint generation from source paths + file metadata + snapshot timestamp.

### Changed

- Branding and version constants bumped to v0.8.2.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.2 as current.
- Test validation now enforces required metadata columns and non-null `buses.bus_uuid`.

## [Schema Contract 0.8.0] - 2026-04-05

### Converter release: Crate version 0.2.1 | Arrow schema v0.8.0

### ⚠️ BREAKING CHANGE

- **Dropped CGMES 2.4.x support** — raptrix-cim-rs now targets **CGMES v3.0+ only** (v17+ CIM standard).
  - Rationale: CGMES 2.4.x remains in legacy use; CGMES 3.0+ (v3.0, v3.0.1, v3.0.2, v3.0.3) is the current, production-grade ENTSO-E standard as of 2025–2026.
  - Benefit: Eliminates dual-track parsing logic, complex difference-file assembly, and fallback heuristics. Parser is now 100% aligned with modern ENTSO-E XSD/UML for cleaner, faster ingestion.
  - Migration: Upstream any legacy CGMES 2.4 datasets to v3.0+ before using raptrix-cim-rs. Most vendor tools (PowerFactory, PSS/ODMS, CIMdesk, CIMbion, etc.) provide automated converters.

### Changed

- Updated schema contract branding to v0.8.0 with CGMES 3.0+ positioning.
- Clarified compatibility policy in `docs/schema-contract.md`: single-track CGMES 3.0+ ingest target (removed dual-track language).
- Updated README, roadmap, and release-sync workflow to reflect v3.0+ compatibility only.
- `SUPPORTED_RPF_VERSIONS` now includes v0.8.0 as the current version; v0.7.1, v0.7.0 remain readable for backward compatibility.

### Added

- Diagram layout support (v0.8.0 continues additive v0.7.1 diagram_objects and diagram_points tables when DL profile present).
- Additional test artifacts in v3.0 format with new diagram layout features.

### Removed

- Conditional CGMES 2.4.x profile auto-detection logic from parser and writer.
- Fallback multi-pattern heuristics for v2.4 vs v3.0 naming conventions.

## [Schema Contract 0.7.1] - 2026-04-04

### Converter release: Crate version 0.2.1

### Added

- Diagram layout optional tables (`diagram_objects`, `diagram_points`) for CGMES DL profile support.
- Metadata flag `raptrix.features.diagram_layout` to indicate presence of diagram tables.
- CLI flags `--dl` and `--no-diagram` for diagram profile control.

## [Unreleased]

### Converter release: Crate version 0.2.0

### Changed

- Bumped the locked schema contract from `v0.6.0` to `v0.7.0` for additive network-voltage and contingency-identity improvements.
- Migrated workspace crates to Rust 2024 edition.
- Auto-detect profile discovery now scans recursively and accepts XML/RDF filename token patterns used across CGMES 2.4.x and 3.x datasets.
- Writer metadata defaults are now configurable through CLI flags (`--base-mva`, `--frequency-hz`, `--study-name`, `--timestamp-utc`).
- Metadata timestamp now defaults to current UTC instead of a fixed epoch placeholder.
- Fallback voltage-name inference now supports broader grid voltage ranges via numeric token extraction instead of a fixed regional list.
- Added BaseVoltage extraction and equipment/BaseVoltage joins so fallback naming can use profile-derived nominal kV when available.
- Added nullable nominal-kV columns to core bus, branch, and transformer tables so downstream tools can consume source voltage provenance directly.
- Added explicit file-level metadata flags for provisional table payloads: `raptrix.features.contingencies_stub` and `raptrix.features.dynamics_stub`.
- Contingencies now use a hybrid path: derive from switch/open-state payloads when available, with stub fallback only when derived rows are unavailable.
- Contingency elements now carry generic `equipment_kind` and `equipment_id` fields for switch and split-bus payloads that do not fit branch/gen/load IDs cleanly.
- `raptrix.features.contingencies_stub` is now emitted conditionally only when placeholder contingency rows are present.
- Dynamics now use a first-pass real extraction path from generator rows (`SynchronousMachine` parameters), with stub fallback only when generator-derived rows are unavailable.
- `raptrix.features.dynamics_stub` now reflects whether dynamics payload is placeholder-derived.
- First-pass `dynamics_models.model_type` is now conservatively inferred from available generator parameters (`GENROU`, `GENCLS`, or `SYNC_MACHINE_EQ`) without requiring a full DY parser.
- Aligned `raptrix.branding` constant text with the documented schema contract value.
- Consolidated metadata key usage through shared schema constants to reduce key drift across crates.
- GitHub workflow now uses `actions/checkout@v6` so the validation pipeline runs on the native Node 24 action runtime instead of a forced compatibility path.

### Documentation

- Added explicit compatibility/versioning rules for forward compatibility and MAJOR/MINOR/PATCH bump criteria in `docs/schema-contract.md`.
- Added cross-repo release synchronization workflow (`docs/release-sync-workflow.md`) and linked it from README.
- Added a 0.8 roadmap note clarifying that richer dynamics coverage remains under active evaluation.

## [Schema Contract 0.6.0] - 2026-03-22

### Converter release: Crate version 0.1.3

### Added

- Optional node-breaker detail tables: `node_breaker_detail`, `switch_detail`, and `connectivity_nodes`.
- Explicit `--node-breaker` CLI flag for opt-in operational topology emission.
- `.rpf` file-level Arrow IPC metadata key `raptrix.features.node_breaker=true` for toolchain-driven activation.
- Zero-copy guarantee for the default planning-model path: strict core bus-branch tables only, memory-mapped `.rpf` Arrow IPC to Arrow, with no extra allocations or copies introduced by node-breaker support.
- Normative parser-author documentation for `.rpf` root layout, root column ordering, row-count metadata trimming, and optional table detection.

### Changed

- Locked schema contract bumped from `v0.5.2` to `v0.6.0` as a MINOR release.
- Documentation now formalizes split versioning: schema contract `v0.6.0` and converter crate `0.1.3`.
- Schema contract now documents enough wire-format detail for third parties to implement a compatible reader without inspecting the Rust source.

### Compatibility

- Backwards compatibility is preserved: existing `v0.5.2` Parquet files remain valid for the core ingest path.
- This is a MINOR bump because the new node-breaker functionality is additive and optional, aligned with Semantic Versioning and interoperability goals.
- PATCH releases remain reserved for fixes only; this release unlocks full operational CGMES fidelity while leaving the lean planning-model core untouched for speed.




