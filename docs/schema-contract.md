<!--
Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power
Copyright (c) 2026 Raptrix Power
-->

# RPF schema contract v0.14.7

Raptrix Power Interchange (`.rpf`) is a solver-oriented Arrow profile, not a lossless serialization of a CIM graph. This contract covers `raptrix-cim-rs` and `raptrix-cim-arrow` **0.8.0**. The CIM ingest target is IEC 61970 CIM 17+ with CGMES 3.0+ profiles. See the [field guide](rpf-field-guide.md) for examples and [migration notes](../MIGRATION.md) for producer changes.

## Compatibility Policy

**Breaking pre-freeze exception:** write `v0.14.7`; read only `v0.14.7` or `0.14.7`. `v0.15.0` is reserved for the external product freeze. Re-emit earlier cases from authoritative inputs. Never restamp an old file: both wire layouts and the electrical meaning of branch ends changed.

- Validate the schema metadata `rpf_version` or `raptrix.version`. At least one must exist. If both exist they must agree **exactly**, including the prefix. Any version in the IPC footer must match the schema stamp. Writers emit both keys with the canonical prefix.
- There is one exact layout per known table, even for zero rows and solved snapshots. Reject renamed, missing, extra or reordered children, changes to nested names, types or nullability, and obsolete aliases such as `dynamics`. No coercion, trailing-field synthesis or snapshot dialects. This includes `multi_section_lines`, `dc_lines_2w`, `switched_shunt_banks` and `generators_solved`.
- All string dictionaries use `Dictionary(Int32, Utf8)`, including `branches.name`, `loads.name`, `transformers_2w.name`, `transformers_3w.name` and `switch_detail.name`. Plain `Utf8` stays plain. Compare decoded strings, never dictionary indices.
- All instants use `Timestamp(Microsecond, UTC)`, including nested `protection_settings_provenance.effective_date`. In `computational_load_profiles`, `model_verified_utc` replaces `model_verified_unix`. Convert source epoch seconds to microseconds once, preserve null and subsecond precision, and never convert durations such as `delay_ms` or `convergence_time_ms`.

## File Container Layout

Use an Apache Arrow IPC **File**, with ZSTD compression by default. The canonical writer emits one root record batch of nullable struct columns. Each struct is a logical table. The executable definitions are [`all_table_schemas()` and `table_schema()`](../raptrix-cim-arrow/src/schema.rs); [`optional_groups()` and the root I/O helpers](../raptrix-cim-arrow/src/io.rs) define selection, ordering and validation.

**Writers** emit all 19 required tables in order, then the selected optional groups in relative order, then unknown extensions. Direct writes sort extensions by name; source patches preserve their relative source order. Post-write validation checks canonical ordering. The required set is structural: a table with no records still has its full schema and a zero row count. In particular, `dc_converters` is required at position 19, without a feature key or opt-in.

**Readers** match root tables by unique name, not ordinal. Reordering root tables alone is not an error. Reject missing required tables, duplicate names and non-struct roots. Preserve unknown struct extensions and their metadata for round trips. This flexibility never extends to children within known tables.

## Table Reconstruction Rules

1. Pad each root column to the largest logical table in the batch, including optional and extension tables. Put real structs first and null structs only in the trailing padding. A valid struct with nullable values is still a row.
2. Read each batch by name. Count valid root structs, reject internal holes, slice each child to that prefix, then combine logical chunks by table. Generic readers support multiple batches; writers and the patch API use one.
3. Require `rpf.rows.<table_name>` for every emitted table, including zero-row companions and extensions. Its nonnegative integer must match the total logical count across batches. Reject stale keys for absent tables and counts that would hide or invent rows.

## Root Column Ordering

Required root columns in writer order:

1. `metadata`
2. `buses`
3. `branches`
4. `multi_section_lines`
5. `dc_lines_2w`
6. `generators`
7. `loads`
8. `fixed_shunts`
9. `switched_shunts`
10. `switched_shunt_banks`
11. `transformers_2w`
12. `transformers_3w`
13. `areas`
14. `zones`
15. `owners`
16. `contingencies`
17. `interfaces`
18. `dynamics_models`
19. `dc_converters`

Optional root columns in writer order (positions with all groups enabled):

20. `node_breaker_detail`
21. `switch_detail`
22. `connectivity_nodes`
23. `diagram_objects`
24. `diagram_points`
25. `buses_solved`
26. `generators_solved`
27. `switched_shunts_solved`
28. `facts_devices`
29. `facts_solved`
30. `protection_contingencies`
31. `topology_changes`
32. `remedial_action_schemes`
33. `contingency_island_analysis`
34. `computational_load_profiles`
35. `contingency_sequences`
36. `facility_memberships`
37. `contingency_outcomes`
38. `sal_provenance`
39. `model_upgrade_audit`
40. `scenario_context`
41. `q_limits_solved`
42. `feasibility_certificate_buses`
43. `connectivity_groups`

## Optional groups and feature keys

`RootWriteOptions` requests groups; it does not prove that they have data. Emit a requested group only when **at least one member has logical rows**. Emit all its member tables together, including any zero-row companions. Omit empty groups, their row keys and their feature keys. For each Boolean key below, `true` must correspond exactly to a populated group. Reject false claims, including absent or empty RAS. Never infer a feature from padding, inherited metadata or the requested options alone.

| RootWriteOptions | Tables in group order | Metadata key |
| --- | --- | --- |
| `include_node_breaker_detail` | `node_breaker_detail`, `switch_detail`, `connectivity_nodes` | `raptrix.features.node_breaker` |
| `include_diagram_layout` | `diagram_objects`, `diagram_points` | `raptrix.features.diagram_layout` |
| `include_solved_state` | `buses_solved`, `generators_solved`, `switched_shunts_solved` | `rpf.solved_state_presence` |
| `include_facts_devices` | `facts_devices` | `raptrix.features.facts` |
| `include_facts_solved` | `facts_solved` | `raptrix.features.facts_solved` |
| `include_protection_contingencies` | `protection_contingencies` | `raptrix.features.protection_contingencies` |
| `include_topology_changes` | `topology_changes` | `raptrix.features.topology_changes` |
| `include_remedial_action_schemes` | `remedial_action_schemes` | `raptrix.features.remedial_action_schemes` |
| `include_contingency_island_analysis` | `contingency_island_analysis` | `raptrix.features.contingency_island_analysis` |
| `include_computational_load_profiles` | `computational_load_profiles` | `raptrix.features.computational_load_profiles` |
| `include_contingency_sequences` | `contingency_sequences` | `raptrix.features.contingency_sequences` |
| `include_facility_memberships` | `facility_memberships` | `raptrix.features.facility_memberships` |
| `include_contingency_outcomes` | `contingency_outcomes` | `raptrix.features.contingency_outcomes` |
| `include_sal_provenance` | `sal_provenance` | `raptrix.features.sal_provenance` |
| `include_model_upgrade_audit` | `model_upgrade_audit` | `raptrix.features.model_upgrade_audit` |
| `include_scenario_context` | `scenario_context` | `raptrix.features.scenario_context` |
| `include_q_limits_solved` | `q_limits_solved` | `raptrix.features.q_limits_solved` |
| `include_feasibility_certificate_buses` | `feasibility_certificate_buses` | `raptrix.features.feasibility_certificate` |
| `include_connectivity_groups` | `connectivity_groups` | `raptrix.features.connectivity_groups` |

- The node-breaker triple and diagram pair are separate all-or-none groups. `connectivity_groups` is independently selectable; CIM can emit it alongside node-breaker detail.
- The base solved triple uses a presence **value**, not a Boolean feature. A seed may populate only its bus member, but neither companion may be dropped.
- `facts_solved` requires populated `facts_devices`; `topology_changes` requires populated `protection_contingencies`. Enforce both dependencies in options and in final data. SAL audit rows have no protection dependency.
- `raptrix.features.contingencies_stub` and `raptrix.features.dynamics_stub` describe placeholder content in required tables. They are not optional-table flags. Neither are `rpf.features.topology_only` and `rpf.features.zero_injection_stub`, which describe export scope.

## File Metadata Keys

Root keys are strings, separate from the typed `metadata` row. In addition to the version and row keys above:

- Stamp `raptrix.branding` with `Raptrix CIM-Arrow / Raptrix Power Interchange v0.14.7 - High-performance open CIM profile (CGMES 3.0+) by Raptrix Power. Copyright (c) 2026 Raptrix Power.` The schema also stamps `rpf.mrid_support = v1`. Optional `rpf.identity.model = hybrid_solver_flat_v1` describes dense solver keys alongside source identities.
- Case exports declare `rpf.case_fingerprint` (deterministic case identity), `rpf.validation_mode` (`topology_only` or `solved_ready`), `rpf.case_mode`, `rpf.solved_state_presence` and `rpf.transformer_representation_mode` (`native_3w` or `expanded`). Keep typed counterparts consistent where present.
- Optional `rpf.default_shunt_control_mode` mirrors `metadata.default_shunt_control_mode`: `planning_full`, `real_time_hot_start` or `real_time_frozen`. It is not an individual device mode. For ZIP coverage see `rpf.loads.zip_fidelity_presence` under [loads](#loads).
- Only actual results carry solver provenance: `rpf.solver.version`, `rpf.solver.iterations`, `rpf.solver.accuracy`, `rpf.solver.mode`, `rpf.solver.slack_bus_id`, `rpf.solver.angle_reference_deg` and `rpf.solver.solved_shunt_state_presence` (`actual_solved` or `not_available`).
- With FACTS inputs, `rpf.facts_solved_state_presence` is `actual_solved` for populated replay or `not_available` otherwise. Omit it without inputs. Protection metadata uses `rpf.protection.fidelity` (`logical` by default, `breaker_level` or `mixed`); RAS uses `rpf.ras.schema_mode = canonical_v12`. Remove these keys with their respective groups.
- Optional topology diagnostics: `rpf.topology.island_count`, `rpf.topology.main_island_bus_count`, `rpf.topology.detached_islands_present`, `rpf.topology.detached_active_network_island_count`, `rpf.topology.detached_active_load_island_count` and `rpf.topology.detached_active_generation_island_count`.

## Case modes and results

- `flat_start_planning` and ordinary `warm_start_planning` omit the solved triple. `not_computed` means no solve ran; `not_available` indicates unavailable state. Neither is evidence of a solution.
- Only `warm_start_planning` may declare `seed_only`. Carry initial voltage magnitudes and angles in `buses_solved`, zero rows in `generators_solved` and `switched_shunts_solved`, and no solver provenance or analysis outcomes.
- `solved_snapshot` with `actual_solved` carries the solved triple and real solver provenance. Individual results can be unknown. No shunt results means zero logical shunt rows and `not_available` for solved shunt state, not a missing group member.
- `hour_ahead_advisory` describes advisory context, not a solved snapshot. Only an actual solved snapshot may carry `contingency_outcomes`. Never write results back into planning setpoints, status or control modes.

## Table Ownership

Apply a solve with [`apply_rpf_patch(source, patch, output)`](../raptrix-cim-arrow/src/patch.rs). Validate **both** inputs, including their version aliases, schema and logical counts. A solver projection cannot reconstruct the original enrichment; save structural edits to the source first.

- **Shared:** merge `metadata` column by column, preferring non-null patch values. Overlay solver keys (`rpf.solver.*`, case mode and solved-state declarations); retain source-specific metadata.
- **Solver:** take `buses_solved`, `generators_solved`, `switched_shunts_solved`, `facts_solved`, `q_limits_solved` and `feasibility_certificate_buses` from the patch when supplied, otherwise retain the source. `contingency_outcomes` is solver-owned with the freshness rule below.
- **Converter:** retain every other table from the source, including `facility_memberships`, `sal_provenance`, `model_upgrade_audit`, `scenario_context`, `facts_devices`, geography, protection, RAS and unknown extensions. Patch copies cannot replace these.

A fresh base solve needs patch-local `rpf.solved_state_presence = actual_solved` and new logical `buses_solved` rows. Replace prior outcomes with fresh outcomes for that solve only. If absent or empty, remove the old table, flag and row key. A metadata-only edit with a copied case-mode label does not invalidate an otherwise unchanged actual solve. A transition to planning or seed-only state must clear outcomes. Rebuild counts and feature flags from the merged logical tables, validate relations and emit canonical stamps even for unprefixed inputs.

## Identity and electrical conventions

Use dense `Int32` bus keys and required `buses.bus_uuid`; equipment mRIDs are optional. Required nominal voltages on buses, branches and transformer terminals must be finite and strictly positive. Bus P/Q, ZIP terms, line impedances, charging and end shunts use the system `metadata.base_mva`. Generator schedules and limits use MW and Mvar. Machine `xd_prime` uses the machine base.

**Branch-only end shunts:** copy PSS/E `GI`, `BI`, `GJ`, `BJ` directly into `branches.g_from`, `b_from`, `g_to`, `b_to` in stored terminal order. They are already per-unit: **do not divide by base MVA**. Keep unavailable ends null, explicit zeros zero and inactive values intact for re-energization. Other formats must supply a documented equivalent or null.

For an energized branch add each end's `g + jb` once to its own diagonal and terminal current calculation. Keep `branches.b_shunt` as total line charging (split `B/2`), never the sum of the ends. `buses.g_shunt` and `buses.b_shunt` are bus-only. Keep bus GL/BL, fixed shunts, switched initial state and transformer magnetizing terms distinct and count each contribution once. An outage removes both end contributions and terminal flows. At fixed voltage the terminal power change is `ΔS = |V|² (g − j b)` pu; `BI = -0.10` at 1 pu on a 100 MVA base draws 10 Mvar.

## Column Reference

The following 43 layouts follow writer order. Every listed field must exist. **Required** means non-null on logical rows; **nullable** allows an unknown value, not a missing column. See [nested layouts](#nested-layouts) for struct children and list element names.

### metadata

One case-summary row in a complete case. `source_format` uses `psse_raw`, `pslf_epc`, `cgmes`, `powerworld`, `rpf` or `other`; `source_identity_scheme` uses `dense_bus_id`, `mrid`, `mixed` or `synthetic_mrid`. Solver convergence and the Q-limit and PV-to-PQ counters remain here. SAL lineage and advisory fields do not.

- `base_mva`: `Float64`, required
- `frequency_hz`: `Float64`, required
- `source_format`: `Dictionary(Int32, Utf8)`, nullable
- `source_format_version`: `Utf8`, nullable
- `source_identity_scheme`: `Dictionary(Int32, Utf8)`, nullable
- `study_name`: `Dictionary(Int32, Utf8)`, required
- `timestamp_utc`: `Timestamp(Microsecond, UTC)`, required
- `raptrix_version`: `Utf8`, required
- `is_planning_case`: `Boolean`, required
- `source_case_id`: `Dictionary(Int32, Utf8)`, required
- `snapshot_timestamp_utc`: `Timestamp(Microsecond, UTC)`, required
- `case_fingerprint`: `Utf8`, required
- `validation_mode`: `Dictionary(Int32, Utf8)`, required
- `custom_metadata`: `Map<Utf8, Utf8>`, nullable
- `case_mode`: `Dictionary(Int32, Utf8)`, required
- `solved_state_presence`: `Dictionary(Int32, Utf8)`, nullable
- `solver_version`: `Utf8`, nullable
- `solver_iterations`: `Int32`, nullable
- `solver_accuracy`: `Float64`, nullable
- `solver_mode`: `Dictionary(Int32, Utf8)`, nullable
- `slack_bus_id_solved`: `Int32`, nullable
- `angle_reference_deg`: `Float64`, nullable
- `solved_shunt_state_presence`: `Dictionary(Int32, Utf8)`, nullable
- `modern_grid_profile`: `Boolean`, required
- `ibr_penetration_pct`: `Float64`, nullable
- `has_ibr`: `Boolean`, required
- `has_smart_valve`: `Boolean`, required
- `has_multi_terminal_dc`: `Boolean`, required
- `study_purpose`: `Utf8`, nullable
- `scenario_tags`: `List<Utf8>`, nullable
- `solver_q_limit_infeasible_count`: `Int32`, nullable
- `pv_to_pq_switch_count`: `Int32`, nullable
- `default_shunt_control_mode`: `Dictionary(Int32, Utf8)`, nullable
- `computational_load_mode`: `Boolean`, nullable

### buses

`type` is `PQ`, `PV` or `Slack`. `q_sched = qg_sched_pu - qd_load_pu` for every bus type. The two components are the signed in-service generation and load sums divided by system base. Use zero for absent contributions and for unknown `p_min_agg`/`p_max_agg`. `v_ang_set` is in radians. `owner_id` is nullable. Coordinates are WGS84 degrees from geographical data, never diagram coordinates.

- `bus_id`: `Int32`, required
- `name`: `Dictionary(Int32, Utf8)`, required
- `type`: `Dictionary(Int32, Utf8)`, required
- `p_sched`: `Float64`, required
- `q_sched`: `Float64`, required
- `v_mag_set`: `Float64`, required
- `v_ang_set`: `Float64`, required
- `q_min`: `Float64`, required
- `q_max`: `Float64`, required
- `g_shunt`: `Float64`, required
- `b_shunt`: `Float64`, required
- `area`: `Int32`, required
- `zone`: `Int32`, required
- `owner_id`: `Int32`, nullable
- `v_min`: `Float64`, required
- `v_max`: `Float64`, required
- `p_min_agg`: `Float64`, required
- `p_max_agg`: `Float64`, required
- `nominal_kv`: `Float64`, required
- `bus_uuid`: `Dictionary(Int32, Utf8)`, required
- `qd_load_pu`: `Float64`, required
- `qg_sched_pu`: `Float64`, required
- `latitude`: `Float64`, nullable
- `longitude`: `Float64`, nullable

### branches

`parent_line_id` links a section to `multi_section_lines.line_id`; `section_index` orders the sections. See [end-shunt conventions](#identity-and-electrical-conventions). FACTS inputs and facility flags are not branch fields.

- `branch_id`: `Int32`, required
- `from_bus_id`: `Int32`, required
- `to_bus_id`: `Int32`, required
- `ckt`: `Dictionary(Int32, Utf8)`, required
- `r`: `Float64`, required
- `x`: `Float64`, required
- `b_shunt`: `Float64`, required
- `tap`: `Float64`, required
- `phase`: `Float64`, required
- `rate_a`: `Float64`, required
- `rate_b`: `Float64`, required
- `rate_c`: `Float64`, required
- `status`: `Boolean`, required
- `owner_id`: `Int32`, nullable
- `name`: `Dictionary(Int32, Utf8)`, nullable
- `from_nominal_kv`: `Float64`, required
- `to_nominal_kv`: `Float64`, required
- `parent_line_id`: `Int32`, nullable
- `section_index`: `Int32`, nullable
- `mrid`: `Utf8`, nullable
- `g_from`: `Float64`, nullable
- `b_from`: `Float64`, nullable
- `g_to`: `Float64`, nullable
- `b_to`: `Float64`, nullable

### multi_section_lines

One logical line per row, with its ordered branch IDs. Do not duplicate the electrical sections when modeling this parent.

- `line_id`: `Int32`, required
- `from_bus_id`: `Int32`, required
- `to_bus_id`: `Int32`, required
- `ckt`: `Utf8`, required
- `section_branch_ids`: `List<Int32>`, required
- `total_r_pu`: `Float64`, required
- `total_x_pu`: `Float64`, required
- `total_b_pu`: `Float64`, required
- `rate_a_mva`: `Float64`, required
- `rate_b_mva`: `Float64`, nullable
- `status`: `Boolean`, required
- `name`: `Utf8`, nullable

### dc_lines_2w

The tie has 15 fields. Control modes include `power`, `current`, `voltage` and `droop`. `p_setpoint_mw` is rectifier DC power irrespective of metering; do not add it to bus schedules. Use `q_from_mvar` and `q_to_mvar` only for fixed injections, not voltage-dependent Q.

- `dc_line_id`: `Int32`, required
- `from_bus_id`: `Int32`, required
- `to_bus_id`: `Int32`, required
- `ckt`: `Utf8`, required
- `r_ohm`: `Float64`, required
- `l_henry`: `Float64`, nullable
- `control_mode`: `Utf8`, required
- `p_setpoint_mw`: `Float64`, nullable
- `i_setpoint_ka`: `Float64`, nullable
- `v_setpoint_kv`: `Float64`, nullable
- `q_from_mvar`: `Float64`, nullable
- `q_to_mvar`: `Float64`, nullable
- `status`: `Boolean`, required
- `name`: `Utf8`, nullable
- `converter_type`: `Utf8`, required

### generators

`generator_id` is the integer primary key. The leaf hierarchy token is `unit`. Model inverter-based resources here with `is_ibr` and `ibr_subtype`. Null `controlled_bus_id` means local regulation; a value identifies the remote target. Ramps are MW/min. Classical parameters belong to `dynamics_models`.

- `generator_id`: `Int32`, required
- `bus_id`: `Int32`, required
- `name`: `Utf8`, nullable
- `unit_type`: `Utf8`, required
- `hierarchy_level`: `Utf8`, required
- `parent_generator_id`: `Int32`, nullable
- `aggregation_count`: `Int32`, nullable
- `status`: `Boolean`, required
- `is_ibr`: `Boolean`, required
- `ibr_subtype`: `Utf8`, nullable
- `p_sched_mw`: `Float64`, required
- `q_sched_mvar`: `Float64`, required
- `p_min_mw`: `Float64`, required
- `p_max_mw`: `Float64`, required
- `q_min_mvar`: `Float64`, required
- `q_max_mvar`: `Float64`, required
- `mbase_mva`: `Float64`, required
- `uol_mw`: `Float64`, nullable
- `lol_mw`: `Float64`, nullable
- `ramp_rate_up_mw_min`: `Float64`, nullable
- `ramp_rate_down_mw_min`: `Float64`, nullable
- `owner_id`: `Int32`, nullable
- `market_resource_id`: `Utf8`, nullable
- `params`: `Map<Utf8, Float64>`, nullable
- `controlled_bus_id`: `Int32`, nullable
- `mrid`: `Utf8`, nullable

### loads

- `bus_id`: `Int32`, required
- `id`: `Dictionary(Int32, Utf8)`, required
- `status`: `Boolean`, required
- `p_pu`: `Float64`, required
- `q_pu`: `Float64`, required
- `p_i_pu`: `Float64`, nullable
- `q_i_pu`: `Float64`, nullable
- `p_y_pu`: `Float64`, nullable
- `q_y_pu`: `Float64`, nullable
- `name`: `Dictionary(Int32, Utf8)`, nullable
- `mrid`: `Utf8`, nullable

ZIP mapping semantics for PSS/E LOAD records (system base `S_base`):

- `p_pu = PL / S_base`
- `q_pu = QL / S_base`
- `p_i_pu = IP / S_base`
- `q_i_pu = IQ / S_base`
- `p_y_pu = YP / S_base`
- `q_y_pu = YQ / S_base`

Sign convention:

- Positive values represent net demand (load consumption) for both active and reactive components.
- Negative values represent net injection.
- Writers must preserve source sign without normalization.

Null/default behavior:

- When source data lacks a ZIP component (or the source format does not provide it), writers must emit `null` for that component.
- Writers must not fabricate zero values to imply absent source data.
- Writers should stamp `rpf.loads.zip_fidelity_presence` as:
  - `not_available` when source/export path does not provide ZIP decomposition terms
  - `partial` when ZIP terms are populated for only a subset of load rows
  - `complete` when ZIP terms are populated (or explicitly zero-valued from source) for all load rows

### fixed_shunts

- `bus_id`: `Int32`, required
- `id`: `Dictionary(Int32, Utf8)`, required
- `status`: `Boolean`, required
- `g_pu`: `Float64`, required
- `b_pu`: `Float64`, required
- `mrid`: `Utf8`, nullable

### switched_shunts

Every parent, including one with no bank rows, needs a unique, nonblank `shunt_id`. Use a nonblank source mRID; otherwise assign `"{bus_id}_shunt_{n}"` once at ingestion, where `n` is the one-based per-bus ordinal in deterministic source order. Carry that ID through filtering, reordering, banks and solved rows. Never regenerate it from output positions. Reject nulls, blanks, duplicate parents, collisions and orphan references. Different dictionaries can assign different indices to the same string.

Prefer `b_init_pu` when known (RAW `BINIT / base_mva`, CIM energized susceptance). `b_steps` contains positive capacitive values; place inductive steps in the bank table. Device mode `locked`, `discrete_voltage` or `continuous_voltage` maps to RAW MODSW 0, 1 or 2 respectively. Other codes are unspecified (null, warn); do not invent Q-band control. Null `regulated_bus_id` means local (SWREG/SWREM zero or self).

- `bus_id`: `Int32`, required
- `status`: `Boolean`, required
- `v_low`: `Float64`, required
- `v_high`: `Float64`, required
- `b_steps`: `List<Float64>`, required
- `current_step`: `Int32`, required
- `b_init_pu`: `Float64`, nullable
- `shunt_id`: `Dictionary(Int32, Utf8)`, required
- `mrid`: `Utf8`, nullable
- `shunt_control_mode`: `Dictionary(Int32, Utf8)`, nullable
- `regulated_bus_id`: `Int32`, nullable

### switched_shunt_banks

Zero or more rows per parent. Join on decoded `shunt_id`, not a bus, dictionary key or row position. `b_mvar` is physical Mvar.

- `shunt_id`: `Dictionary(Int32, Utf8)`, required
- `bank_id`: `Int32`, required
- `b_mvar`: `Float64`, required
- `status`: `Boolean`, required
- `step`: `Int32`, required

### transformers_2w

- `from_bus_id`: `Int32`, required
- `to_bus_id`: `Int32`, required
- `ckt`: `Dictionary(Int32, Utf8)`, required
- `r`: `Float64`, required
- `x`: `Float64`, required
- `winding1_r`: `Float64`, required
- `winding1_x`: `Float64`, required
- `winding2_r`: `Float64`, required
- `winding2_x`: `Float64`, required
- `g`: `Float64`, required
- `b`: `Float64`, required
- `tap_ratio`: `Float64`, required
- `nominal_tap_ratio`: `Float64`, required
- `phase_shift`: `Float64`, required
- `vector_group`: `Dictionary(Int32, Utf8)`, required
- `rate_a`: `Float64`, required
- `rate_b`: `Float64`, required
- `rate_c`: `Float64`, required
- `status`: `Boolean`, required
- `name`: `Dictionary(Int32, Utf8)`, nullable
- `from_nominal_kv`: `Float64`, required
- `to_nominal_kv`: `Float64`, required
- `mrid`: `Utf8`, nullable
- `tap_min`: `Float64`, nullable
- `tap_max`: `Float64`, nullable
- `tap_limit_unit`: `Dictionary(Int32, Utf8)`, nullable
- `n_positions`: `Int32`, nullable
- `tap_step`: `Float64`, nullable
- `tap_control_mode`: `Int32`, nullable
- `regulated_bus_id`: `Int32`, nullable
- `operation_time_min`: `Float64`, nullable

On-wire authority for min/max units is **`tap_limit_unit`**. Readers must not re-derive units from `tap_control_mode` / COD. `tap_limit_unit_from_cod` is a **writer helper** (PSS/E default mapping lives in `raptrix-psse-rs`); other decks may stamp `degrees` on non-3 CODs.

#### Writer normalization

If COD is 0, the control block is absent, or the discrete grid is incomplete → write **all eight columns null**. Do not write `tap_control_mode = 0` with non-null RMA/RMI. Prefer `normalize_tap_control` so `tap_step` is filled from the derived grid and consumers do not reimplement the formula.

#### Validity predicate (`usable_tap_control`)

Solvers answer *can I step this device?* from the derived grid, not from the COD integer alone.

```text
usable_tap_control =
  tap_control_mode is non-null and != 0
  AND tap_limit_unit in {ratio, degrees}
  AND tap_min, tap_max finite
  AND tap_max > tap_min
  AND n_positions > 1
  AND tap_step is null or equals derived_tap_step(tap_min, tap_max, n_positions)
```

Everything else → treat as **fixed / incomplete** (ignore the range columns). Canonical implementation: `raptrix_cim_arrow::usable_tap_control` / `normalize_tap_control`.

### transformers_3w

The eight tap controls apply to the H winding only, using the 2W rules. `native_3w` represents each physical unit here. `expanded` represents it by three star-connected 2W legs instead, with no active 3W row. Never model both forms as active. Resolve facility identity before expansion.

- `bus_h_id`: `Int32`, required
- `bus_m_id`: `Int32`, required
- `bus_l_id`: `Int32`, required
- `star_bus_id`: `Int32`, nullable
- `ckt`: `Dictionary(Int32, Utf8)`, required
- `r_hm`: `Float64`, required
- `x_hm`: `Float64`, required
- `r_hl`: `Float64`, required
- `x_hl`: `Float64`, required
- `r_ml`: `Float64`, required
- `x_ml`: `Float64`, required
- `tap_h`: `Float64`, required
- `tap_m`: `Float64`, required
- `tap_l`: `Float64`, required
- `phase_shift`: `Float64`, required
- `vector_group`: `Dictionary(Int32, Utf8)`, required
- `rate_a`: `Float64`, required
- `rate_b`: `Float64`, required
- `rate_c`: `Float64`, required
- `status`: `Boolean`, required
- `name`: `Dictionary(Int32, Utf8)`, nullable
- `nominal_kv_h`: `Float64`, required
- `nominal_kv_m`: `Float64`, required
- `nominal_kv_l`: `Float64`, required
- `mrid`: `Utf8`, nullable
- `tap_min`: `Float64`, nullable
- `tap_max`: `Float64`, nullable
- `tap_limit_unit`: `Dictionary(Int32, Utf8)`, nullable
- `n_positions`: `Int32`, nullable
- `tap_step`: `Float64`, nullable
- `tap_control_mode`: `Int32`, nullable
- `regulated_bus_id`: `Int32`, nullable
- `operation_time_min`: `Float64`, nullable

### areas

- `area_id`: `Int32`, required
- `name`: `Dictionary(Int32, Utf8)`, required
- `interchange_mw`: `Float64`, nullable

### zones

- `zone_id`: `Int32`, required
- `name`: `Dictionary(Int32, Utf8)`, required

### owners

- `owner_id`: `Int32`, required
- `name`: `Utf8`, required
- `short_name`: `Utf8`, nullable
- `type`: `Utf8`, nullable
- `params`: `Map<Utf8, Float64>`, nullable

### contingencies

Unique nonblank `contingency_id`; only definitions belong here. `tpl_category` is `P1` through `P7`, `unspecified` or null (untagged). `reserved` true prevents trimming, false declines reservation and null allows inference from protection or study lists.

- `contingency_id`: `Dictionary(Int32, Utf8)`, required
- `elements`: `List<Struct>`, required
- `tpl_category`: `Dictionary(Int32, Utf8)`, nullable
- `reserved`: `Boolean`, nullable

Application inference: 1 element → N-1; 2+ elements → simultaneous; a `protection_contingencies` row → reserved simultaneous; a `contingency_sequences` row or study pair → sequential N-1-1. Do not use `protection_contingencies.sequence` (`delay_ms`) as a P3/P6 intervening window.

### interfaces

- `interface_id`: `Int32`, required
- `name`: `Dictionary(Int32, Utf8)`, required
- `monitored_branches`: `List<Int32>`, required
- `transfer_limit_mw`: `Float64`, required

### dynamics_models

- `bus_id`: `Int32`, required
- `gen_id`: `Dictionary(Int32, Utf8)`, required
- `model_type`: `Dictionary(Int32, Utf8)`, required
- `params`: `Map<Utf8, Float64>`, required
- `perc1_params`: `Struct`, nullable
- `classical_params`: `Struct`, nullable

CIM DY ingestion (CGMES 3.0 / CIM100 and CIM16-namespace Dynamics files) resolves exciter, governor, and stabilizer blocks to the equipment mRID and, when `dyn_dictionary` has a 1:1 class, writes the PSS/E `model_type` with `source_dy=1`. Classes without a PSS/E equivalent keep the CIM class name and `psse_equiv=0`. `classical_params` is filled for machine rows. Vendor classes enter through `convert --dy-extension-map`.

Dynamics population rules for downstream consumers:

- Writers SHOULD prefer DY-profile-linked model rows when CGMES DY input is present and references a known generator.
- Writers SHOULD include parsed numeric DY parameters in `params` using normalized lowercase keys derived from CIM field names.
- When DY coverage is partial, writers SHOULD fall back to EQ-derived rows for unmatched generators to preserve generator coverage.
- When no generator-linked dynamics can be derived from DY or EQ, writers MAY emit a placeholder row and set `raptrix.features.dynamics_stub = true`.
- `model_type` is an open string vocabulary. Writers MAY emit CIM class names (for example `SynchronousMachineDynamics`) or extension names (for example `raptrix.smart_valve.v1`).
- For non-CIM extensions, writers SHOULD use namespaced `model_type` values and namespaced `params` keys to avoid collisions.
- Positional keys are `p1`..`pN` (1-based). `p0` is not legal. CIM Dynamics does not emit a positional copy of a named column.
- When `params_named = 1`, dictionary names are also present. Those names must not collide with `pN`, `iconN`, `conN`, or provenance keys. `WTTQA1` breakpoints are `pwr1`..`pwr4`.
- A length mismatch stays positional and sets `token_count_mismatch = 1`.
- `classical_params` for `GENROU`, `GENROE`, `GENSAL`, `GENSAE`, and `GENCLS` is filled from dictionary `H`, `D`, and `xd_prime` (`GENCLS` has no `xd_prime`).
- Provenance keys currently emitted in `params` are:
  - `source_dy = 1.0` for DY-linked rows
  - `source_dyr = 1.0` for PSS/E DYR rows
  - `source_eq_fallback = 1.0` for EQ fallback rows
  - `source_stub = 1.0` for placeholder rows
  - `params_named`, `dict_code`, `icon_count`, `con_count` on dictionary rows
  - `token_count_mismatch = 1.0` when a dictionary model’s token count does not match
  - `source_cim_class`, `psse_equiv`, `model_mapped` on the CIM path

### dc_converters

Required, converter-owned, even with zero rows. A shorthand tie without terminal data contributes no invented records. Each detailed terminal has a unique `(dc_line_id, role)` resolving to the tie: `rectifier` at `from_bus_id`, `inverter` at `to_bus_id`. Match `converter_kind` to `converter_type` (`lcc` or `vsc`). At most one meter end per tie; both false means unknown.

Use finite values, `n_bridges` from 1 to 12 and positive `ebas_kv` when provided. Ideal LCC Q(V) requires `n_bridges`, `ebas_kv`, `tr` and `tap`; do not invent missing values. The eight fields from `ac_control` onward are null for LCC. VSC `ac_control` uses `v_ac` (pu) or `q` (Mvar).

- `dc_line_id`: `Int32`, required
- `bus_id`: `Int32`, required
- `role`: `Utf8`, required
- `converter_kind`: `Utf8`, required
- `n_bridges`: `Int32`, nullable
- `ebas_kv`: `Float64`, nullable
- `tr`: `Float64`, nullable
- `tap`: `Float64`, nullable
- `tap_min`: `Float64`, nullable
- `tap_max`: `Float64`, nullable
- `xc_ohm`: `Float64`, nullable
- `alpha_deg`: `Float64`, nullable
- `gamma_deg`: `Float64`, nullable
- `is_meter_end`: `Boolean`, required
- `ac_control`: `Utf8`, nullable
- `ac_setpoint`: `Float64`, nullable
- `q_min_mvar`: `Float64`, nullable
- `q_max_mvar`: `Float64`, nullable
- `s_max_mva`: `Float64`, nullable
- `i_max_ka`: `Float64`, nullable
- `loss_const_mw`: `Float64`, nullable
- `loss_i_mw_per_ka`: `Float64`, nullable

### node_breaker_detail

- `switch_id`: `Dictionary(Int32, Utf8)`, required
- `switch_type`: `Dictionary(Int32, Utf8)`, required
- `from_bus_id`: `Int32`, nullable
- `to_bus_id`: `Int32`, nullable
- `connectivity_node_a`: `Dictionary(Int32, Utf8)`, nullable
- `connectivity_node_b`: `Dictionary(Int32, Utf8)`, nullable
- `is_open`: `Boolean`, nullable
- `normal_open`: `Boolean`, nullable
- `status`: `Boolean`, nullable

### switch_detail

- `switch_id`: `Dictionary(Int32, Utf8)`, required
- `name`: `Dictionary(Int32, Utf8)`, nullable
- `switch_type`: `Dictionary(Int32, Utf8)`, required
- `is_open`: `Boolean`, nullable
- `normal_open`: `Boolean`, nullable
- `retained`: `Boolean`, nullable

### connectivity_nodes

- `connectivity_node_mrid`: `Dictionary(Int32, Utf8)`, required
- `topological_node_mrid`: `Dictionary(Int32, Utf8)`, nullable
- `bus_id`: `Int32`, nullable

### diagram_objects

Preserve IEC 61970-453 layout by `(diagram_id, element_id)` and store raw diagram coordinates. Rotation is clockwise in degrees. Null rotation and drawing order default to zero for display.

- `element_id`: `Utf8`, required
- `element_type`: `Utf8`, required
- `diagram_id`: `Utf8`, required
- `rotation`: `Float32`, nullable
- `visible`: `Boolean`, required
- `draw_order`: `Int32`, nullable

### diagram_points

- `element_id`: `Utf8`, required
- `diagram_id`: `Utf8`, required
- `seq`: `Int32`, required
- `x`: `Float64`, required
- `y`: `Float64`, required

#### seq conventions by element_type

- `bus`: `seq=0` left endpoint of the bus bar, `seq=1` right endpoint.
- `branch`: `seq=0` from-end terminal, `seq=N` to-end terminal, intermediate values are bend vertices.
- `generator`, `load`, `fixed_shunt`: `seq=0` symbol center or connection point.
- `breaker`: `seq=0` terminal-1 side, `seq=1` terminal-2 side.
- `connectivity_node`: `seq=0` connection point.

### buses_solved

`bus_type_solved` is a nullable dictionary of `PQ`, `PV` and `Slack`. It may differ from planning intent after reactive-limit enforcement. Angles here are degrees.

- `bus_id`: `Int32`, required
- `v_mag_pu`: `Float64`, nullable
- `v_ang_deg`: `Float64`, nullable
- `p_inj_pu`: `Float64`, nullable
- `q_inj_pu`: `Float64`, nullable
- `bus_type_solved`: `Dictionary(Int32, Utf8)`, nullable
- `provenance`: `Dictionary(Int32, Utf8)`, nullable

### generators_solved

Join `(bus_id, id)` to the generator bus and **derived machine label**: prefer nonblank `generators.mrid`, otherwise use a deterministic unique label such as `"{bus_id}:{name}"`. Use that same label for `dynamics_models.gen_id` and contingency `gen_id`. There is no `generators.id`; the integer `generator_id` is not this label. When both units are present, `p_mw = p_actual_pu × base_mva` and `q_mvar = q_actual_pu × base_mva`.

- `bus_id`: `Int32`, required
- `id`: `Dictionary(Int32, Utf8)`, required
- `p_actual_pu`: `Float64`, nullable
- `q_actual_pu`: `Float64`, nullable
- `p_mw`: `Float64`, nullable
- `q_mvar`: `Float64`, nullable
- `status`: `Boolean`, nullable
- `pv_to_pq`: `Boolean`, nullable
- `provenance`: `Dictionary(Int32, Utf8)`, nullable

### switched_shunts_solved

Reuse the required parent `shunt_id` and its bus. The solved position is one-based when energized. Do not overwrite the initial state.

- `bus_id`: `Int32`, required
- `shunt_id`: `Dictionary(Int32, Utf8)`, required
- `current_step_solved`: `Int32`, nullable
- `b_pu_solved`: `Float64`, nullable
- `provenance`: `Dictionary(Int32, Utf8)`, nullable

### facts_devices

The only authoritative FACTS inputs. Identify each device separately by `device_id`, even when several share a branch or bus. Resolve a branch or bus target explicitly; report ambiguous parallel circuits rather than guessing from an unordered bus pair. Write `smartvalve` for SmartValve (normalize source `SV` or `smart_valve`). Control modes include `series_impedance`, `phase_shift`, `voltage_injection` and `bypass`. A PST on the same path retains its own transformer controls.

- `device_id`: `Dictionary(Int32, Utf8)`, required
- `branch_id`: `Int32`, nullable
- `bus_id`: `Int32`, nullable
- `device_type`: `Dictionary(Int32, Utf8)`, required
- `status`: `Boolean`, required
- `control_mode`: `Dictionary(Int32, Utf8)`, nullable
- `target_flow_mw`: `Float64`, nullable
- `x_min_pu`: `Float64`, nullable
- `x_max_pu`: `Float64`, nullable
- `voltage_injection_mag_pu`: `Float64`, nullable
- `voltage_injection_angle_deg`: `Float64`, nullable
- `response_time_ms`: `Float64`, nullable
- `rating_mva`: `Float64`, nullable
- `dynamics_model_ref`: `Dictionary(Int32, Utf8)`, nullable
- `params`: `Map<Utf8, Float64>`, nullable
- `name`: `Dictionary(Int32, Utf8)`, nullable

### facts_solved

Replay results join to `facts_devices.device_id`; they are not controls. In particular, the solved `injected_voltage_*` names differ from the input `voltage_injection_*` names.

- `device_id`: `Dictionary(Int32, Utf8)`, required
- `effective_x_pu`: `Float64`, nullable
- `injected_voltage_mag_pu`: `Float64`, nullable
- `injected_voltage_angle_deg`: `Float64`, nullable
- `p_effect_mw`: `Float64`, nullable
- `q_effect_mvar`: `Float64`, nullable
- `status`: `Boolean`, nullable

### protection_contingencies

Join to `contingencies.contingency_id`. `tripped_elements` uses the same shape as `elements`; `breaker_ids` may refine a logical group with switch identities. A non-null `topology_change_id` must resolve to a post-event delta. `data_confidence` describes modeled, inferred or assumed data. Tolerate unknown scheme and change-type tokens.

- `contingency_id`: `Dictionary(Int32, Utf8)`, required
- `protection_group_id`: `Dictionary(Int32, Utf8)`, required
- `name`: `Utf8`, nullable
- `scheme_type`: `Dictionary(Int32, Utf8)`, required
- `initiating_equipment_kind`: `Dictionary(Int32, Utf8)`, nullable
- `initiating_equipment_id`: `Dictionary(Int32, Utf8)`, nullable
- `tripped_elements`: `List<Struct>`, required
- `sequence`: `List<Struct>`, nullable
- `topology_change_id`: `Int32`, nullable
- `data_confidence`: `Dictionary(Int32, Utf8)`, required
- `breaker_ids`: `List<Utf8>`, nullable
- `params`: `Map<Utf8, Float64>`, nullable

### topology_changes

Post-event deltas only, each with its own unique key. `provenance` can distinguish `declared` intent from `solved` changes. SAL changes belong in `model_upgrade_audit`.

- `topology_change_id`: `Int32`, required
- `contingency_id`: `Dictionary(Int32, Utf8)`, nullable
- `change_type`: `Dictionary(Int32, Utf8)`, required
- `affected_bus_ids`: `List<Int32>`, required
- `resulting_islands`: `List<Struct>`, nullable
- `isolated_element_count`: `Int32`, nullable
- `summary`: `Utf8`, nullable
- `provenance`: `Dictionary(Int32, Utf8)`, nullable
- `params`: `Map<Utf8, Float64>`, nullable

### remedial_action_schemes

Canonical executable RAS/SPS representation. Link applicable contingency IDs to definitions. Use arming and trigger conditions and ordered actions, not protection-event rows as a substitute for executable schemes.

- `ras_id`: `Dictionary(Int32, Utf8)`, required
- `name`: `Utf8`, nullable
- `authority`: `Utf8`, nullable
- `model_version`: `Utf8`, nullable
- `enabled`: `Boolean`, required
- `arming_window`: `Struct`, nullable
- `arming_filters`: `List<Struct>`, nullable
- `arming_conditions`: `List<Struct>`, nullable
- `trigger_filters`: `List<Struct>`, nullable
- `trigger_conditions`: `List<Struct>`, required
- `sequence_steps`: `List<Struct>`, required
- `remedial_action`: `Dictionary(Int32, Utf8)`, nullable
- `scheme_kind`: `Dictionary(Int32, Utf8)`, nullable
- `remedial_action_elements`: `List<Struct>`, nullable
- `applicable_contingency_ids`: `List<Utf8>`, nullable
- `notes`: `Utf8`, nullable
- `data_confidence`: `Dictionary(Int32, Utf8)`, required
- `params`: `Map<Utf8, Float64>`, nullable

### contingency_island_analysis

Audit of topology filtering by `contingency_id`, independent of solver outcomes.

- `contingency_id`: `Dictionary(Int32, Utf8)`, required
- `classification`: `Dictionary(Int32, Utf8)`, nullable
- `filter_reason`: `Dictionary(Int32, Utf8)`, nullable
- `island_load_mw`: `Float64`, nullable
- `island_gen_mw`: `Float64`, nullable
- `bus_count`: `Int32`, nullable
- `max_kv`: `Float64`, nullable
- `is_main_island`: `Boolean`, nullable
- `excluded_from_events`: `Boolean`, nullable
- `params_snapshot_json`: `Utf8`, nullable

### computational_load_profiles

When `metadata.computational_load_mode` is true, require a nonempty profile table and exactly one of `bus_id` or `load_id` per row. Power is physical MW. `priority` ranges from 1 (highest) through 5, null lowest. `trip_study_percentiles` uses 0–100 percentage points; null or empty supplies no study defaults. `it_pe_fraction` and `cooling_fraction` each use 0–1 and together must not exceed 1. `cooling_trip_v_pu` must be finite in (0, 2]. A supplied sag window is finite and nonnegative; a positive count needs a positive window. These are parameters, not live simulation state.

- `bus_id`: `Int32`, nullable
- `load_id`: `Dictionary(Int32, Utf8)`, nullable
- `seasonal_envelope`: `List<Struct>`, nullable
- `buildout_schedule`: `List<Struct>`, nullable
- `ramp_rate_up_mw_per_min`: `Float32`, nullable
- `ramp_rate_down_mw_per_min`: `Float32`, nullable
- `it_load_percent`: `Float32`, nullable
- `non_it_load_percent`: `Float32`, nullable
- `it_allocation_mode`: `Dictionary(Int32, Utf8)`, nullable
- `ups_config`: `Map<Utf8, Float64>`, nullable
- `pcc_relay_settings`: `Map<Utf8, Float64>`, nullable
- `onsite_gen_bess_mw`: `Float32`, nullable
- `onsite_gen_parallel`: `Boolean`, nullable
- `bess_ramp_rate_mw_per_min`: `Float32`, nullable
- `facility_use_case_percent`: `Map<Utf8, Float64>`, nullable
- `mrid`: `Utf8`, nullable
- `poi_name`: `Utf8`, nullable
- `facility_class`: `Dictionary(Int32, Utf8)`, nullable
- `priority`: `Int32`, nullable
- `max_step_drop_mw`: `Float32`, nullable
- `trip_study_percentiles`: `List<Float32>`, nullable
- `common_mode_group`: `Utf8`, nullable
- `voltage_sensitivity_hint`: `Float32`, nullable
- `transfer_to_backup_threshold_pu`: `Float32`, nullable
- `transfer_delay_ms`: `Float32`, nullable
- `reconnection_criteria`: `Map<Utf8, Float64>`, nullable
- `ride_through_capability`: `Map<Utf8, Float64>`, nullable
- `voltage_transfer_curve`: `List<Struct>`, nullable
- `disturbance_counter`: `Struct`, nullable
- `reconnection_params`: `Struct`, nullable
- `voltage_measurement`: `Struct`, nullable
- `protection_settings_provenance`: `Struct`, nullable
- `frequency_transfer_curve`: `List<Struct>`, nullable
- `ride_through_requirement`: `Struct`, nullable
- `it_pe_fraction`: `Float64`, nullable
- `cooling_fraction`: `Float64`, nullable
- `cooling_trip_v_pu`: `Float64`, nullable
- `multi_sag_count`: `UInt8`, nullable
- `multi_sag_window_s`: `Float64`, nullable
- `envelope_preset`: `Utf8`, nullable
- `model_verified_utc`: `Timestamp(Microsecond, UTC)`, nullable
- `qualified_change_pending`: `Boolean`, nullable

#### Reference `envelope_preset` tags

`KNOWN_ENVELOPE_PRESETS` in `raptrix-cim-arrow/src/schema.rs` is the single list. Consumers copy it. It is not a closed wire enum. An unrecognized non-empty tag loads. Validators may warn. They must not reject the file.

| Tag | Screening meaning owned by the consumer |
| --- | --- |
| `nerc_prc_029_2026` | NERC Project 2026-02 / 2026-03 (`PRC-029` / `CLO-001`) reference. Continuous band \[0.90, 1.10\] pu. |
| `pjm_att_d2_2026` | PJM Manual 14D Attachment D-2 reference. Continuous band \[0.90, 1.10\] pu. Deep-sag cooling reference 0.35 pu. 90% recovery applies to the non-cooling share. |
| `ercot_nogrr_282_2026` | ERCOT NOGRR 282 reference. Continuous band \[0.90, 1.10\] pu. Deep-sag cooling reference 0.35 pu. Multi-sag statement is checked, not simulated. |
| `wecc_llb_2026` | WECC large-load baseline reference. Continuous band \[0.90, 1.10\] pu. |

Consumer recovery, when a site is compliant (`qualified_change_pending` is not true) and the checked voltage is below `cooling_trip_v_pu`:

`P_post_recovery = 0.90 * P_0 * (1 - cooling_fraction)`

That formula is not evaluated by this crate.

### contingency_sequences

Unique sequence ID and two distinct contingency references in application order. Prefer single-element endpoints; any multi-element endpoint is simultaneous. The adjustment window is in minutes. Provenance tokens: `planner_file`, `ems_export`, `rpf`, `autonomous`.

- `sequence_id`: `Dictionary(Int32, Utf8)`, required
- `primary_contingency_id`: `Dictionary(Int32, Utf8)`, required
- `secondary_contingency_id`: `Dictionary(Int32, Utf8)`, required
- `intervening_window_min`: `Int32`, nullable
- `tpl_category`: `Dictionary(Int32, Utf8)`, nullable
- `provenance`: `Dictionary(Int32, Utf8)`, nullable

### facility_memberships

One sparse row per `(equipment_kind, equipment_id)`. The kind is the **plural table name**. Prefer the target's trimmed nonblank mRID as `equipment_id`. An optional `mrid` must agree with the target. Otherwise use these keys from [the membership implementation](../raptrix-cim-arrow/src/facility_membership.rs):

- `branches`: decimal `branch_id`.
- `multi_section_lines`: decimal `line_id`.
- `transformers_2w`: `"{from_bus_id}:{to_bus_id}:{ckt.trim()}"`.
- `transformers_3w`: `"{bus_h_id}:{bus_m_id}:{bus_l_id}:{ckt.trim()}"`.

Trim outer identity whitespace, including circuit padding, on serialization and lookup. Preserve terminal order, case, internal spaces and leading zeros. Reject invalid kinds, blank IDs, ambiguous or dangling targets and duplicates or collisions after trimming. Resolve each flag independently: explicit section value (including false), else parent, else unknown. Never write inherited values back as overrides. `tags` distinguishes null, `[]` and populated lists of plain non-null UTF-8 strings.

- `equipment_kind`: `Dictionary(Int32, Utf8)`, required
- `equipment_id`: `Utf8`, required
- `mrid`: `Utf8`, nullable
- `is_secured`: `Boolean`, nullable
- `is_bes`: `Boolean`, nullable
- `is_bps`: `Boolean`, nullable
- `is_bptf`: `Boolean`, nullable
- `tags`: `List<Utf8>`, nullable

### contingency_outcomes

Solver-owned, at most one row per evaluated `contingencies.contingency_id`. The six analysis values are nullable, not planning columns. Omit the entire table in planning cases. See [patch freshness](#table-ownership).

- `contingency_id`: `Dictionary(Int32, Utf8)`, required
- `risk_score`: `Float64`, nullable
- `cleared_by_reserves`: `Boolean`, nullable
- `voltage_collapse_flag`: `Boolean`, nullable
- `recovery_possible`: `Boolean`, nullable
- `recovery_time_min`: `Float64`, nullable
- `greedy_reserve_summary`: `Utf8`, nullable

### sal_provenance

Converter-owned case lineage, at most one row. The last two fields describe upgrade convergence, not the current solver run.

- `baseline_source_case_id`: `Utf8`, nullable
- `original_model_version`: `Utf8`, nullable
- `target_baseline_version`: `Utf8`, nullable
- `is_sal_enhanced`: `Boolean`, nullable
- `sal_enhancement_timestamp`: `Timestamp(Microsecond, UTC)`, nullable
- `cim_model_version_used`: `Utf8`, nullable
- `planning_ready`: `Boolean`, nullable
- `upgrade_summary`: `Utf8`, nullable
- `convergence_time_ms`: `Float64`, nullable
- `convergence_iterations`: `Int32`, nullable

### model_upgrade_audit

Converter-owned baseline upgrade history. `topology_change_id` is unique within this table, not a foreign key into `topology_changes`. `change_source` and `applied_phase` describe the upgrade.

- `topology_change_id`: `Int32`, required
- `change_type`: `Dictionary(Int32, Utf8)`, required
- `affected_bus_ids`: `List<Int32>`, required
- `summary`: `Utf8`, nullable
- `params`: `Map<Utf8, Float64>`, nullable
- `change_source`: `Dictionary(Int32, Utf8)`, nullable
- `applied_phase`: `Dictionary(Int32, Utf8)`, nullable

### scenario_context

Use `scenario_context_id` as the key and match `case_id` to `metadata.case_fingerprint`. Record creation in UTC microseconds. The last three fields carry advisory and real-time context formerly kept on `metadata`.

- `scenario_context_id`: `Int32`, required
- `case_id`: `Utf8`, required
- `source_type`: `Utf8`, required
- `priority`: `Utf8`, required
- `violation_type`: `Utf8`, nullable
- `nerc_recovery_status`: `Utf8`, nullable
- `recovery_time_min`: `Float64`, nullable
- `cleared_by_reserves`: `Boolean`, nullable
- `planning_feedback_flag`: `Boolean`, required
- `planning_assumption_violated`: `Utf8`, nullable
- `recommended_action`: `Utf8`, nullable
- `investigation_summary`: `Utf8`, nullable
- `load_forecast_error_pct`: `Float64`, nullable
- `created_timestamp_utc`: `Timestamp(Microsecond, UTC)`, required
- `params`: `Map<Utf8, Float64>`, nullable
- `hour_ahead_uncertainty_band`: `Float64`, nullable
- `commitment_source`: `Utf8`, nullable
- `real_time_discovery`: `Boolean`, nullable

### q_limits_solved

Per-bus net reactive targets after limit enforcement, in pu, for a solved snapshot.

- `bus_id`: `Int32`, required
- `q_net_target_pu`: `Float64`, required

### feasibility_certificate_buses

Optional post-solve checks keyed by `buses.bus_id`; null checks are unknown, not passes.

- `bus_id`: `Int32`, required
- `is_pv`: `Boolean`, nullable
- `switched_to_pq`: `Boolean`, nullable
- `q_gen_pu`: `Float64`, nullable
- `complementarity_ok`: `Boolean`, nullable
- `voltage_box_ok`: `Boolean`, nullable
- `violation_kind`: `Dictionary(Int32, Utf8)`, nullable

### connectivity_groups

- `topological_bus_id`: `Int32`, required
- `topological_node_mrid`: `Dictionary(Int32, Utf8)`, required
- `connectivity_node_mrids`: `List<Utf8>`, required
- `connectivity_count`: `Int32`, required

Default solver-facing bus construction is at TP `TopologicalNode` level:

- EQ `Terminal.ConnectivityNode` references are mapped to TP topological groups.
- Dense `buses.bus_id` values are assigned by sorted TopologicalNode mRID.
- `branches.from_bus_id` / `branches.to_bus_id` and `generators.bus_id` follow the collapsed topology.

This policy improves interoperability and reduces matrix dimensions versus raw
ConnectivityNode granularity while preserving CIM semantics.

Identifier compatibility note:

- TP parsing accepts either `rdf:ID` or `rdf:about` for `TopologicalNode` and
  `ConnectivityNode` identity extraction.
- When `rdf:about` is used, a leading `#` is stripped before mRID mapping.

## Nested layouts

The following notation gives child order. `?` marks a nullable child; `D` means `Dictionary(Int32, Utf8)`, `F` means `Float32`, `N` means `Float64`, `I` means `Int32`, `B` means `Boolean` and `S` means `Utf8`. All list elements are non-null and named `item` unless explicitly named below. Maps are unsorted with a non-null `entries` struct and non-null `key` and `value` children of the indicated types.

### Contingency and protection children

- `contingencies.elements` and `protection_contingencies.tripped_elements`: `element {element_type:D, branch_id:I?, bus_id:I?, gen_id:D?, load_id:D?, amount_mw:N?, status_change:B, equipment_kind:D?, equipment_id:D?}`.
- `protection_contingencies.sequence`: `step_item {step:I, delay_ms:N?, equipment_kind:D?, equipment_id:D?}`.
- `topology_changes.resulting_islands`: `island {island_index:I, bus_ids:List<I>, energized:B?}`.

Element tokens include `branch_outage`, `gen_trip`, `load_shed`, `shunt_switch`, `split_bus` and `protection_event`. Normalize the input token `generator_trip` to `gen_trip` on write. When the machine key is known, also set `equipment_kind=generator` and `equipment_id` to the decimal `generator_id`. A `protection_event` references protection details by contingency ID. Mark placeholder `split_bus` events as stubs, not computed breaker actions.

### Remedial action children

- `arming_window`: `{armed:B?, arm_delay_ms:N?, disarm_delay_ms:N?, rearm_delay_ms:N?, max_operations:I?}`.
- `arming_filters` and `trigger_filters`: `filter {target_type:D, target_id:D, operator:D?, threshold:N?, unit:D?, source_table:D?, source_column:D?}`.
- `arming_conditions` and `trigger_conditions`: `condition {condition_id:D, lhs_ref:S, comparator:D, rhs_kind:D, rhs_value:N?, rhs_ref:S?, duration_ms:N?}`.
- `sequence_steps`: `step {step_index:I, delay_ms:N?, priority:I?, merit_order:I?, action_set:List<action>, rollback_on_fail:B?}`.
- Each `action_set` and `remedial_action_elements`: `action {element_id:D, action_type:D, target_type:D, target_id:D, amount_mw:N?, amount_pct:N?, status_change:B?, params:Map<S, N>?}`.

### Dynamics and computational-load children

- `classical_params`: `{H:N?, D:N?, xd_prime:N?, mbase_mva:N?}`. Prefer typed fields over duplicate map keys.
- `perc1_params`: `{perc1_voltage_ride_through_pu:N?, perc1_frequency_ride_through_hz:N?, perc1_reactive_power_ceiling_pu:N?, perc1_active_power_recovery_rate_pu_per_s:N?, perc1_voltage_support_time_sec:N?, perc1_frequency_support_time_sec:N?}`.
- `seasonal_envelope`: `{season:S, min_mw:F, max_mw:F, pf:F}`. `buildout_schedule`: `{year:I, mw:F}`.
- `voltage_transfer_curve`: `{v_pu:F, t_ms:F, polarity:D, action:D, mw_fraction:F?, load_class:D?}`. `frequency_transfer_curve` replaces only `v_pu` with `f_hz:F`. Polarity is `under` or `over`; actions are `transfer`, `trip` or `partial_transfer`. Null fraction defaults to 1; load class is `it`, `mechanical` or `all` (default). An empty voltage curve means no curve.
- `disturbance_counter`: `{strike_limit:I?, window_sec:F?, qualifying_v_pu:F?, qualifying_duration_ms:F?, latch_permanent:B?}`.
- `reconnection_params`: `{v_recover_pu:F?, delay_ms:F?, ramp_mw_per_min:F?, manual_reset_required:B?, restore_fraction:F?, restore_time_s:F?}`. Supply both restore fields or neither; the fraction is in (0, 1].
- `voltage_measurement`: `{basis:D?, filter_time_constant_ms:F?, location:D?, reset_hysteresis_pu:F?}`. Bases: `positive_sequence_rms`, `minimum_phase_rms`. Locations: `poi`, `facility_lv`.
- `protection_settings_provenance`: `{source:D?, profile_id:S?, effective_date:Timestamp(Microsecond, UTC)?}`. Sources: `site_verified`, `oem_default`, `study_assumption`.
- `ride_through_requirement`: `{voltage_bands:List<{v_low_pu:F, v_high_pu:F, t_ms:F?}>?, frequency_bands:List<{f_low_hz:F, f_high_hz:F, t_ms:F?}>?}`. Null time means continuous connection within the band. These requirements are distinct from the facility's configured transfer behavior.

## Parser Author Checklist

1. Open the IPC file, verify the version and reject conflicting schema or footer stamps. Accept only `v0.14.7` and `0.14.7`.
2. Locate **19 required root tables** by name, including `dc_converters` even at zero rows. Check every known layout recursively. Enforce root ordering on canonical output, not on generic input.
3. Reconstruct logical rows before joins, validate every count and reject missing, duplicate or stale keys. Preserve unknown extensions.
4. Check group completeness, dependencies and exact flags against final logical rows. Distinguish required zero-row tables, empty companions, stubs and warm-start seeds.
5. Check case mode, real versus seeded state, solver provenance, and outcome ownership and freshness. Validate foreign keys, including shunt parents, DC roles, contingency references, topology changes and facility targets.
6. Check units, terminal orientation, null versus zero, positive nominal kV and voltage-control targets. Verify round trips with independent dictionaries, reordered rows, subsecond timestamps and all three tag-list states.

## Historical context

These milestones explain the current design; they are **not** additional readable versions.

- v0.7–v0.8 established TP collapse, split-bus preservation, optional node-breaker and diagram detail, separate solved state, angle references and FACTS replay. The base solved triple is not a per-contingency result set.
- v0.9–v0.10 unified IBRs with generators, added ZIP terms and explicit bus Q decomposition, remote regulation, seed-only warm starts and typed computational loads.
- v0.11–v0.12 introduced [protection events](adr/0001-protection-informed-contingencies.md), RAS, island audits, stable mRIDs, SAL history, feasibility checks and geography. For equivalent source data, RAS applicability comes from contingency IDs, actions from tripped equipment and step timing from protection delays. Keep post-event topology separate.
- v0.13 introduced source-neutral identity and typed classical parameters; [v0.13.1 research](V0131_VOLTAGE_TRANSFER_CURVE_RESEARCH.md) motivated typed transfer and reconnection data.
- v0.14.0–v0.14.3 added [sequential events](adr/0002-rpf-v014-funnel-portability.md), facility flags, tap grids and [device shunt modes](switched-shunt-control-0.14.3.md). The earlier compatibility windows and inline flag and outcome locations are superseded.
- [v0.14.4](dc-and-shunt-ends-0.14.4.md) introduced DC terminals, branch ends and frequency response. v0.14.5 locked dynamics parameter names; v0.14.6 added screening data. v0.14.7 corrects end-shunt units and ownership, standardizes identities and timestamps, and separates membership, results, SAL lineage and upgrade audits from their former host tables.

## Change Checklist

1. Update `raptrix-cim-arrow/src/schema.rs` and any affected helpers in `raptrix-cim-arrow/src/io.rs`.
2. Document version, ordered fields, nested types, ownership and migration here and in the field guide. Renames, removals, reordering, type and nullability changes are breaking.
3. Test schema construction, direct writes, patch exports, readback and rejection of obsolete layouts.
4. Align release notes, migration instructions and README capabilities with the executable contract.
