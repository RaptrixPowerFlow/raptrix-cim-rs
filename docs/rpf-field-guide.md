<!--
Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power
Copyright (c) 2026 Raptrix Power
-->

# RPF Field Guide — Plain-English Reference

An `.rpf` case is an [Apache Arrow IPC file](https://arrow.apache.org/docs/format/IPC.html). Each named root column is a table: planning data, optional network detail or results. Start with the case mode, then read tables by name and trim padding before interpreting the data.

**RPF v0.14.7, CIM and CIM-Arrow 0.8.0:** writers emit `v0.14.7` with default ZSTD compression. Readers accept only `v0.14.7` and `0.14.7`. This is a breaking pre-freeze change. [Re-emit older cases](../MIGRATION.md) from authoritative inputs; never change only the stamp. The [schema contract](schema-contract.md) gives exact rules, including [nested fields](schema-contract.md#nested-layouts).

## Case modes

Read `rpf.case_mode` together with `rpf.solved_state_presence`. A case label is not evidence that a solve ran.

- `flat_start_planning`: start from planning data without solved tables.
- `warm_start_planning`: start from supplied estimates. Only `seed_only` carries the solved group here: bus voltage seeds in `buses_solved`, zero rows in both companion tables and no solver provenance.
- `solved_snapshot`: `actual_solved` means real results. Read the bus, generator and switched-shunt group together. A device table can have zero rows if there are no corresponding results.
- `hour_ahead_advisory`: forecast and operational context, not a solved snapshot.

`not_computed` means a solve has not run. `not_available` means the result is unavailable. Never treat either as zero output or promote seeded voltages to actual results.

## File-level metadata keys

These strings belong to the root schema, not the typed `metadata` table.

- Read `rpf_version` or `raptrix.version`. If both are present they must match exactly, including the `v` prefix. Reject conflicting footer stamps too. Writers set both keys and `raptrix.branding` (Raptrix Power).
- `rpf.case_fingerprint` identifies the case. `rpf.validation_mode` distinguishes `topology_only` from `solved_ready`. `rpf.mrid_support = v1` describes source identity support; optional `rpf.identity.model = hybrid_solver_flat_v1` combines bus numbers and source IDs.
- `rpf.transformer_representation_mode` distinguishes native three-winding units from expanded legs. `rpf.default_shunt_control_mode` is a solver default, not a per-device mode. `rpf.loads.zip_fidelity_presence` describes ZIP coverage (`not_available`, `partial`, `complete`).
- For actual results, `rpf.solver.version`, `rpf.solver.iterations`, `rpf.solver.accuracy` and `rpf.solver.mode` describe the solve. Compare angles in the same frame using `rpf.solver.slack_bus_id` and `rpf.solver.angle_reference_deg`. `rpf.solver.solved_shunt_state_presence` and `rpf.facts_solved_state_presence` distinguish `actual_solved` from `not_available` for those results.
- `rpf.rows.<table_name>` gives the logical row count, including zero. Each root column has the same physical length in a batch, because shorter tables end in null structs. An optional table may be the longest one.

## Optional groups

The writer includes a group when requested and at least one member has logical rows. Include **every** companion, even a zero-row companion. Omit all-empty groups and their keys. A Boolean feature must be `true` exactly when its group has data; the solved triple uses a presence value instead. Do not infer flags from padding, inherited metadata or options alone.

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

`facts_solved` needs populated `facts_devices`; `topology_changes` needs populated `protection_contingencies`. `raptrix.features.contingencies_stub` and `raptrix.features.dynamics_stub` mark placeholders in required tables. They do not enable optional tables. `rpf.features.topology_only` and `rpf.features.zero_injection_stub` describe export scope.

## Table-by-table field guide

The first **19 required tables** run from `metadata` through `dc_converters`, followed by 24 optional tables in writer order. A nullable field can contain null, but its column must still exist. Decode dictionary strings before comparing them; dictionary indices belong to individual arrays. Every timestamp is `Timestamp(Microsecond, UTC)`, including nested dates. Convert source seconds once, retain subsecond precision and nulls, and leave durations in their stated units.

### `metadata`

One summary row for a complete case. Keep solve statistics here. Use `sal_provenance` for baseline upgrades and `scenario_context` for advisory fields.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `base_mva` | `Float64` | required | The system MVA base for per-unit conversion. Almost always 100.0. Divide MVA values by this number to get per-unit. |
| `frequency_hz` | `Float64` | required | System frequency. 60.0 for North America, 50.0 for most of Europe and Asia. |
| `source_format` | `Dictionary(Int32, Utf8)` | nullable | Source family: `psse_raw`, `pslf_epc`, `cgmes`, `powerworld`, `rpf` or `other`. |
| `source_format_version` | `Utf8` | nullable | Optional version string for the source format (e.g. `"3.0"` for CGMES). |
| `source_identity_scheme` | `Dictionary(Int32, Utf8)` | nullable | Optional closed set: `dense_bus_id` \| `mrid` \| `mixed` \| `synthetic_mrid`. How equipment identity was assigned. |
| `study_name` | `Dictionary(Int32, Utf8)` | required | Human-readable study name. |
| `timestamp_utc` | `Timestamp(Microsecond, UTC)` | required | Native Arrow UTC timestamp of when this file was created (microsecond precision). |
| `raptrix_version` | `Utf8` | required | Same as the `raptrix.version` metadata key. |
| `is_planning_case` | `Boolean` | required | Legacy boolean. True when `case_mode` is any planning variant. Prefer checking `case_mode` directly. |
| `source_case_id` | `Dictionary(Int32, Utf8)` | required | Source case identifier, such as a CGMES case name. |
| `snapshot_timestamp_utc` | `Timestamp(Microsecond, UTC)` | required | Native Arrow UTC timestamp of the original dataset, distinct from the export timestamp. |
| `case_fingerprint` | `Utf8` | required | Same as `rpf.case_fingerprint` metadata key. |
| `validation_mode` | `Dictionary(Int32, Utf8)` | required | Same as `rpf.validation_mode` metadata key. |
| `custom_metadata` | `Map<Utf8, Utf8>` | nullable | Arbitrary additional metadata attached at export time. |
| `case_mode` | `Dictionary(Int32, Utf8)` | required | Planning, solved snapshot or hour-ahead advisory; see case modes. |
| `solved_state_presence` | `Dictionary(Int32, Utf8)` | nullable | Whether the file carries computed results, seeds or neither. |
| `solver_version` | `Utf8` | nullable | Solver version string. Null for planning cases. |
| `solver_iterations` | `Int32` | nullable | Newton-Raphson iterations. Null for planning cases. |
| `solver_accuracy` | `Float64` | nullable | Final mismatch norm. Null for planning cases. |
| `solver_mode` | `Dictionary(Int32, Utf8)` | nullable | Bus control mode at convergence. Null for planning cases. |
| `slack_bus_id_solved` | `Int32` | nullable | The `bus_id` used as the angle reference (slack bus) in the solve. Prevents silent reference-frame mismatch when solved snapshots are re-used. Null for planning cases. |
| `angle_reference_deg` | `Float64` | nullable | The angle value in degrees assigned to the slack bus during the solve, almost always 0.0. Null for planning cases. |
| `solved_shunt_state_presence` | `Dictionary(Int32, Utf8)` | nullable | `actual_solved` when the `switched_shunts_solved` table is present and authoritative; `not_available` when the solver did not track discrete shunt steps. Null for planning cases. |
| `modern_grid_profile` | `Boolean` | required | Whether the case uses the modern-grid profile. |
| `ibr_penetration_pct` | `Float64` | nullable | Inverter-based resource share in percent. |
| `has_ibr` | `Boolean` | required | Whether any inverter-based resources are identified. |
| `has_smart_valve` | `Boolean` | required | Whether SmartValve equipment is identified. |
| `has_multi_terminal_dc` | `Boolean` | required | Indicates multi-terminal DC; the two-terminal tables do not encode a multi-terminal grid. |
| `study_purpose` | `Utf8` | nullable | What question the case was prepared to answer. |
| `scenario_tags` | `List<Utf8>` | nullable | Plain text labels for selecting or grouping scenarios. |
| `solver_q_limit_infeasible_count` | `Int32` | nullable | Number of buses with infeasible reactive limits in the solve. |
| `pv_to_pq_switch_count` | `Int32` | nullable | Number of PV-to-PQ switches during the solve. |
| `default_shunt_control_mode` | `Dictionary(Int32, Utf8)` | nullable | When present, downstream solvers will default to this shunt mode (`planning_full` \| `real_time_hot_start` \| `real_time_frozen`). Enables fully declarative planning ↔ real-time handoff. Null when unspecified. |
| `computational_load_mode` | `Boolean` | nullable | True activates computational-load profile validation. |

### `buses`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Dense bus identifier used by equipment and result tables. |
| `name` | `Dictionary(Int32, Utf8)` | required | Human-readable bus name from the CIM dataset. |
| `type` | `Dictionary(Int32, Utf8)` | required | Bus type token: `PQ` (load), `PV` (voltage-controlled), or `Slack` (angle reference). Replaces the old Int8 codes 1/2/3. |
| `p_sched` | `Float64` | required | Scheduled net active power injection in per-unit. Positive = generation, negative = load. |
| `q_sched` | `Float64` | required | Scheduled net reactive injection: `qg_sched_pu - qd_load_pu`. |
| `v_mag_set` | `Float64` | required | Voltage magnitude setpoint in pu. |
| `v_ang_set` | `Float64` | required | Starting voltage angle in radians, unlike solved angles in degrees. |
| `q_min` | `Float64` | required | Minimum reactive power capability in per-unit. |
| `q_max` | `Float64` | required | Maximum reactive power capability in per-unit. |
| `g_shunt` | `Float64` | required | Bus-only shunt conductance in pu. |
| `b_shunt` | `Float64` | required | Bus-only shunt susceptance in pu. Positive is capacitive. |
| `area` | `Int32` | required | Foreign key into the `areas` table. |
| `zone` | `Int32` | required | Foreign key into the `zones` table. |
| `owner_id` | `Int32` | nullable | Reference to `owners.owner_id` when known. |
| `v_min` | `Float64` | required | Voltage lower operating limit in per-unit. Typically 0.95. |
| `v_max` | `Float64` | required | Voltage upper operating limit in per-unit. Typically 1.05. |
| `p_min_agg` | `Float64` | required | Aggregate minimum generation in per-unit across all generators at this bus. Write `0` when unknown or the bus is not aggregated. |
| `p_max_agg` | `Float64` | required | Aggregate maximum generation in per-unit across all generators at this bus. Write `0` when unknown or the bus is not aggregated. |
| `nominal_kv` | `Float64` | required | Required nominal voltage level in kilovolts from the CIM `BaseVoltage`. Must be finite and strictly greater than 0. |
| `bus_uuid` | `Dictionary(Int32, Utf8)` | required | Stable bus identity, for example the CIM TopologicalNode mRID. |
| `qd_load_pu` | `Float64` | required | Signed in-service reactive load on the system base; positive for inductive demand. |
| `qg_sched_pu` | `Float64` | required | Scheduled in-service reactive generation on the system base. |
| `latitude` | `Float64` | nullable | Optional WGS84 latitude in degrees. Sourced from CIM GL `Location` + `PositionPoint` (yPosition). When GL attaches to an `ACLineSegment`, the line’s first/last vertices are applied to the from/to buses. Used by viewers for relative north→south ordering — not a GIS map projection. Null when unavailable. |
| `longitude` | `Float64` | nullable | Optional WGS84 longitude in degrees. Sourced from CIM GL `Location` + `PositionPoint` (xPosition). Same line-endpoint → bus resolution as `latitude`. Null when unavailable. |

### `branches`

Keep line charging and the two end admittances separate. PSS/E `GI/BI/GJ/BJ` are already per-unit on the system base. **Do not divide by base MVA or add them to bus shunts.** Preserve the stored orientation, null for unavailable values, explicit zero for a known zero, and all four fields while the branch is out of service.

When energized, each end contributes its own `g + jb` to its terminal diagonal, separately from half the total charging `B`. At 1 pu on a 100 MVA base, `BI = -0.10` draws 10 Mvar at the from end. That contribution disappears on outage and returns on restoration. Do not count bus GL/BL, fixed or switched shunts, or transformer magnetizing terms a second time.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `branch_id` | `Int32` | required | Dense sequential ID. |
| `from_bus_id` | `Int32` | required | The sending-end bus (foreign key into `buses`). |
| `to_bus_id` | `Int32` | required | The receiving-end bus (foreign key into `buses`). |
| `ckt` | `Dictionary(Int32, Utf8)` | required | Circuit identifier. Used to distinguish parallel lines between the same pair of buses. |
| `r` | `Float64` | required | Series resistance in per-unit. |
| `x` | `Float64` | required | Series reactance in pu. |
| `b_shunt` | `Float64` | required | Total line charging susceptance in per-unit. Represents the distributed capacitance of the line. |
| `tap` | `Float64` | required | Off-nominal tap ratio. 1.0 for normal transmission lines; varies for transformer end-modeled lines. |
| `phase` | `Float64` | required | Phase shift in degrees. 0.0 for normal lines. |
| `rate_a` | `Float64` | required | Normal continuous thermal rating. |
| `rate_b` | `Float64` | required | Short-term rating. |
| `rate_c` | `Float64` | required | Emergency rating. |
| `status` | `Boolean` | required | True = in service, False = out of service. |
| `owner_id` | `Int32` | nullable | Reference to `owners.owner_id` when known. |
| `name` | `Dictionary(Int32, Utf8)` | nullable | Human-readable line name. Null if not provided. |
| `from_nominal_kv` | `Float64` | required | Required nominal kV at the from-end bus. Must be finite and strictly greater than 0. |
| `to_nominal_kv` | `Float64` | required | Required nominal kV at the to-end bus. Must be finite and strictly greater than 0. |
| `parent_line_id` | `Int32` | nullable | Reference to `multi_section_lines.line_id` for a section. |
| `section_index` | `Int32` | nullable | Position of this section in the parent line. |
| `mrid` | `Utf8` | nullable | Stable equipment mRID when available. |
| `g_from` | `Float64` | nullable | From-end conductance `GI` in pu. |
| `b_from` | `Float64` | nullable | From-end susceptance `BI` in pu. |
| `g_to` | `Float64` | nullable | To-end conductance `GJ` in pu. |
| `b_to` | `Float64` | nullable | To-end susceptance `BJ` in pu. |

### `multi_section_lines`

One row describes the logical parent, not an extra electrical branch. Follow `section_branch_ids` to the physical sections.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `line_id` | `Int32` | required | Logical line identifier. |
| `from_bus_id` | `Int32` | required | Terminal bus in stored order. |
| `to_bus_id` | `Int32` | required | Terminal bus in stored order. |
| `ckt` | `Utf8` | required | Circuit identifier; preserve leading zeros. |
| `section_branch_ids` | `List<Int32>` | required | Ordered `branches.branch_id` values for the physical sections. |
| `total_r_pu` | `Float64` | required | Total series resistance in pu. |
| `total_x_pu` | `Float64` | required | Total series reactance in pu. |
| `total_b_pu` | `Float64` | required | Total line charging in pu. |
| `rate_a_mva` | `Float64` | required | Normal rating in MVA. |
| `rate_b_mva` | `Float64` | nullable | Short-term rating in MVA. |
| `status` | `Boolean` | required | True when in service. |
| `name` | `Utf8` | nullable | Display name. |

### `dc_lines_2w`

One 15-column tie per line. Do not copy its schedule into `buses.p_sched`. Detailed AC terminals are in `dc_converters`.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `dc_line_id` | `Int32` | required | Tie identifier used by `dc_converters`. |
| `from_bus_id` | `Int32` | required | Terminal bus in stored order. |
| `to_bus_id` | `Int32` | required | Terminal bus in stored order. |
| `ckt` | `Utf8` | required | Circuit identifier; preserve leading zeros. |
| `r_ohm` | `Float64` | required | DC resistance in ohms. |
| `l_henry` | `Float64` | nullable | DC inductance in henries. |
| `control_mode` | `Utf8` | required | Control strategy, e.g. `power`, `current`, `voltage` or `droop`. |
| `p_setpoint_mw` | `Float64` | nullable | Rectifier DC power in MW, even if metered at the inverter. |
| `i_setpoint_ka` | `Float64` | nullable | DC current target in kA. |
| `v_setpoint_kv` | `Float64` | nullable | DC voltage target in kV. |
| `q_from_mvar` | `Float64` | nullable | Fixed rectifier-side reactive injection in Mvar; null for voltage-dependent Q. |
| `q_to_mvar` | `Float64` | nullable | Fixed inverter-side reactive injection in Mvar; null for voltage-dependent Q. |
| `status` | `Boolean` | required | True when in service. |
| `name` | `Utf8` | nullable | Display name. |
| `converter_type` | `Utf8` | required | Terminal technology, matching `dc_converters.converter_kind`. |

### `generators`

These are planning values in **MW and Mvar**, not per-unit outputs. Conventional and inverter-based resources (IBRs) share this table. Treat missing ramps as unknown. Look for inertia `H`, damping `D` and machine-base `xd_prime` in `dynamics_models.classical_params`.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `generator_id` | `Int32` | required | Dense Int32 primary key for the machine. There is no `generators.id` column. |
| `bus_id` | `Int32` | required | The bus this generator connects to. |
| `name` | `Utf8` | nullable | Human-readable generator name. |
| `unit_type` | `Utf8` | required | Technology or category of generating unit. |
| `hierarchy_level` | `Utf8` | required | Aggregation level. Leaf units use the default token `unit`. |
| `parent_generator_id` | `Int32` | nullable | Reference to the parent aggregate in this table. |
| `aggregation_count` | `Int32` | nullable | Number of units represented by the aggregate. |
| `status` | `Boolean` | required | True = in service. |
| `is_ibr` | `Boolean` | required | True for an inverter-based resource. |
| `ibr_subtype` | `Utf8` | nullable | Technology detail for an inverter-based resource. |
| `p_sched_mw` | `Float64` | required | Scheduled active output in MW, not a solved result. |
| `q_sched_mvar` | `Float64` | required | Scheduled reactive output in Mvar. |
| `p_min_mw` | `Float64` | required | Lower active power limit in MW. |
| `p_max_mw` | `Float64` | required | Upper active power limit in MW. |
| `q_min_mvar` | `Float64` | required | Lower reactive power limit in Mvar. |
| `q_max_mvar` | `Float64` | required | Upper reactive power limit in Mvar. |
| `mbase_mva` | `Float64` | required | Machine MVA base. Used to convert machine-specific per-unit quantities. |
| `uol_mw` | `Float64` | nullable | Upper operating limit in MW. |
| `lol_mw` | `Float64` | nullable | Lower operating limit in MW. |
| `ramp_rate_up_mw_min` | `Float64` | nullable | Upward ramp capability in MW per minute. |
| `ramp_rate_down_mw_min` | `Float64` | nullable | Downward ramp capability in MW per minute. |
| `owner_id` | `Int32` | nullable | Reference to `owners.owner_id` when known. |
| `market_resource_id` | `Utf8` | nullable | Market identifier, independent of machine key and mRID. |
| `params` | `Map<Utf8, Float64>` | nullable | Additional numeric parameters. |
| `controlled_bus_id` | `Int32` | nullable | Dense `bus_id` of the bus whose voltage is regulated when the setpoint applies to a **remote** bus (PSS/E **IREG**; CIM **RegulatingControl**). **`null` = local** regulation at the generator’s terminal bus; a non-null value is the remote target. **Example:** generator on `bus_id=12` regulating remote bus `904` → `controlled_bus_id=904`. |
| `mrid` | `Utf8` | nullable | Optional stable CIM mRID for the machine. Distinct from market resource IDs. |

### `loads`

The first P/Q pair is constant power. Additional current and admittance terms complete the ZIP model. Preserve component signs and distinguish missing terms from explicit zero.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | The bus this load connects to. |
| `id` | `Dictionary(Int32, Utf8)` | required | Load identifier, unique per bus. |
| `status` | `Boolean` | required | True = in service. |
| `p_pu` | `Float64` | required | Constant-power active demand in pu on the system base. |
| `q_pu` | `Float64` | required | Constant-power reactive demand in pu on the system base. |
| `p_i_pu` | `Float64` | nullable | Constant-current active component in pu. |
| `q_i_pu` | `Float64` | nullable | Constant-current reactive component in pu. |
| `p_y_pu` | `Float64` | nullable | Constant-admittance active component in pu. |
| `q_y_pu` | `Float64` | nullable | Constant-admittance reactive component in pu. |
| `name` | `Dictionary(Int32, Utf8)` | nullable | Human-readable load name. |
| `mrid` | `Utf8` | nullable | Optional stable equipment identity. Null when unavailable. |

### `fixed_shunts`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | The bus this shunt device connects to. |
| `id` | `Dictionary(Int32, Utf8)` | required | Device identifier. |
| `status` | `Boolean` | required | True = in service. |
| `g_pu` | `Float64` | required | Shunt conductance in pu. Positive consumes real power. |
| `b_pu` | `Float64` | required | Shunt susceptance in per-unit. Positive = produces reactive power (capacitor). |
| `mrid` | `Utf8` | nullable | Optional stable equipment identity. Null when unavailable. |

### `switched_shunts`

Assign `shunt_id` once per parent at ingestion, even if there are no banks. Prefer a nonblank source mRID; otherwise use `"{bus_id}_shunt_{n}"`, where `n` starts at one per bus in deterministic source order. For example, two unnamed shunts on bus 12 can be `12_shunt_1` and `12_shunt_2`. If the first is filtered out, the second **stays** `12_shunt_2`. Reject blank, null or duplicate parent IDs, including synthetic collisions.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Bus where the parent shunt connects. |
| `status` | `Boolean` | required | True = in service. |
| `v_low` | `Float64` | required | Lower voltage limit that triggers switching (per-unit). |
| `v_high` | `Float64` | required | Upper voltage limit that triggers switching (per-unit). |
| `b_steps` | `List<Float64>` | required | Capacitive step values in pu. CIM stores cumulative values. |
| `current_step` | `Int32` | required | Initial position; positive indices start at one. Zero denotes no active step. |
| `b_init_pu` | `Float64` | nullable | Authoritative initial susceptance when known, in pu. For RAW, `BINIT / base_mva`. |
| `shunt_id` | `Dictionary(Int32, Utf8)` | required | Required unique parent identity, even for a device with no child rows. |
| `mrid` | `Utf8` | nullable | Optional stable equipment identity (may equal `shunt_id` when mRID-backed). Null when unavailable. |
| `shunt_control_mode` | `Dictionary(Int32, Utf8)` | nullable | Per-device bank mode: `locked`, `discrete_voltage`, or `continuous_voltage`. Null = unspecified. Not `default_shunt_control_mode`. |
| `regulated_bus_id` | `Int32` | nullable | Remote regulated bus. Null = local. |

### `switched_shunt_banks`

Many bank rows can share one parent ID. Join on the decoded `shunt_id` even when dictionaries differ. A bank without a matching parent is invalid; neither a row offset nor `bus_id` identifies the device.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `shunt_id` | `Dictionary(Int32, Utf8)` | required | Required decoded parent ID from `switched_shunts`. |
| `bank_id` | `Int32` | required | Bank identifier within the parent. |
| `b_mvar` | `Float64` | required | Signed bank contribution in Mvar; negative for inductive steps. |
| `status` | `Boolean` | required | True when in service. |
| `step` | `Int32` | required | Step position associated with this bank. |

### `transformers_2w`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `from_bus_id` | `Int32` | required | First winding bus in stored order. |
| `to_bus_id` | `Int32` | required | Second winding bus in stored order. |
| `ckt` | `Dictionary(Int32, Utf8)` | required | Circuit identifier for parallel transformers between the same buses. |
| `r` | `Float64` | required | Total leakage resistance referred to the primary in per-unit. |
| `x` | `Float64` | required | Total leakage reactance referred to the primary in per-unit. |
| `winding1_r` | `Float64` | required | First winding resistance in pu. |
| `winding1_x` | `Float64` | required | First winding reactance in pu. |
| `winding2_r` | `Float64` | required | Second winding resistance in pu. |
| `winding2_x` | `Float64` | required | Second winding reactance in pu. |
| `g` | `Float64` | required | Core (magnetizing) conductance in per-unit. Represents core losses. |
| `b` | `Float64` | required | Core (magnetizing) susceptance in per-unit. |
| `tap_ratio` | `Float64` | required | Off-nominal turns ratio in per-unit. 1.0 = nominal tap. |
| `nominal_tap_ratio` | `Float64` | required | The nameplate nominal turns ratio. |
| `phase_shift` | `Float64` | required | Phase shift introduced by windings in degrees. Non-zero for phase-shifting transformers. |
| `vector_group` | `Dictionary(Int32, Utf8)` | required | IEC winding connection code, e.g. `Dyn11`, `YNyn0`. |
| `rate_a` | `Float64` | required | Normal thermal rating. |
| `rate_b` | `Float64` | required | Short-term rating. |
| `rate_c` | `Float64` | required | Emergency rating. |
| `status` | `Boolean` | required | True = in service. |
| `name` | `Dictionary(Int32, Utf8)` | nullable | Human-readable name. |
| `from_nominal_kv` | `Float64` | required | Positive, finite nominal kV of the first winding. |
| `to_nominal_kv` | `Float64` | required | Positive, finite nominal kV of the second winding. |
| `mrid` | `Utf8` | nullable | Stable equipment mRID when available. |
| `tap_min` | `Float64` | nullable | Lower tap limit (RAW RMI). Null when fixed. |
| `tap_max` | `Float64` | nullable | Upper tap limit (RAW RMA). Null when fixed. |
| `tap_limit_unit` | `Dictionary(Int32, Utf8)` | nullable | `ratio` or `degrees`. Required on a usable block. On-wire authority for min/max units — do not re-derive from `tap_control_mode`. |
| `n_positions` | `Int32` | nullable | RAW NTP. Null unless NTP>1. |
| `tap_step` | `Float64` | nullable | `(tap_max-tap_min)/(n_positions-1)`. Never inferred from `tap_ratio`. |
| `tap_control_mode` | `Int32` | nullable | RAW COD for the controllable winding. Null when fixed. |
| `regulated_bus_id` | `Int32` | nullable | RAW CONT. Null = local. |
| `operation_time_min` | `Float64` | nullable | Not in RAW. Null = missing timing; recovery may assume or reject as `missing_timing`. |

### `transformers_3w`

In `native_3w` mode the physical unit appears here. In `expanded` mode it becomes three star-connected 2W legs. Do not activate both representations. The tap-control block here describes the H winding only.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_h_id` | `Int32` | required | High-voltage winding bus. |
| `bus_m_id` | `Int32` | required | Medium-voltage winding bus. |
| `bus_l_id` | `Int32` | required | Low-voltage winding bus. |
| `star_bus_id` | `Int32` | nullable | Internal fictitious bus at the transformer star point. Null if not present in the source case. |
| `ckt` | `Dictionary(Int32, Utf8)` | required | Circuit identifier. |
| `r_hm` | `Float64` | required | H–M pair resistance in pu. |
| `x_hm` | `Float64` | required | H–M pair reactance in pu. |
| `r_hl` | `Float64` | required | H–L pair resistance in pu. |
| `x_hl` | `Float64` | required | H–L pair reactance in pu. |
| `r_ml` | `Float64` | required | M–L pair resistance in pu. |
| `x_ml` | `Float64` | required | M–L pair reactance in pu. |
| `tap_h` | `Float64` | required | High-voltage winding tap ratio. |
| `tap_m` | `Float64` | required | Medium-voltage winding tap ratio. |
| `tap_l` | `Float64` | required | Low-voltage winding tap ratio. |
| `phase_shift` | `Float64` | required | Phase shift in degrees. |
| `vector_group` | `Dictionary(Int32, Utf8)` | required | IEC winding connection code. |
| `rate_a` | `Float64` | required | Normal thermal rating. |
| `rate_b` | `Float64` | required | Short-term rating. |
| `rate_c` | `Float64` | required | Emergency rating. |
| `status` | `Boolean` | required | True = in service. |
| `name` | `Dictionary(Int32, Utf8)` | nullable | Human-readable name. |
| `nominal_kv_h` | `Float64` | required | Positive, finite nominal kV of the H winding. |
| `nominal_kv_m` | `Float64` | required | Positive, finite nominal kV of the M winding. |
| `nominal_kv_l` | `Float64` | required | Positive, finite nominal kV of the L winding. |
| `mrid` | `Utf8` | nullable | Stable equipment mRID when available. |
| `tap_min` | `Float64` | nullable | Lower tap limit on the H winding. Null when fixed. |
| `tap_max` | `Float64` | nullable | Upper tap limit on the H winding. Null when fixed. |
| `tap_limit_unit` | `Dictionary(Int32, Utf8)` | nullable | `ratio` or `degrees`. Required on a usable block. On-wire authority for min/max units — do not re-derive from `tap_control_mode`. |
| `n_positions` | `Int32` | nullable | RAW NTP. Null unless NTP>1. |
| `tap_step` | `Float64` | nullable | `(tap_max-tap_min)/(n_positions-1)`. Never inferred from `tap_ratio`. |
| `tap_control_mode` | `Int32` | nullable | RAW COD for the controllable winding. Null when fixed. |
| `regulated_bus_id` | `Int32` | nullable | RAW CONT. Null = local. |
| `operation_time_min` | `Float64` | nullable | Not in RAW. Null = missing timing; recovery may assume or reject as `missing_timing`. |

### `areas`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `area_id` | `Int32` | required | Control-area key referenced by `buses.area`. |
| `name` | `Dictionary(Int32, Utf8)` | required | Display name. |
| `interchange_mw` | `Float64` | nullable | Scheduled area interchange in MW. |

### `zones`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `zone_id` | `Int32` | required | Geographic or administrative key referenced by `buses.zone`. |
| `name` | `Dictionary(Int32, Utf8)` | required | Display name. |

### `owners`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `owner_id` | `Int32` | required | Primary key used by bus, branch and generator owner references. |
| `name` | `Utf8` | required | Display name. |
| `short_name` | `Utf8` | nullable | Abbreviated owner label. |
| `type` | `Utf8` | nullable | Owner category. |
| `params` | `Map<Utf8, Float64>` | nullable | Additional numeric parameters. |

### `contingencies`

These rows define events, not analysis results. A single element describes an N-1 event. Multiple elements in one row happen simultaneously; use `contingency_sequences` for ordered N-1-1 pairs. Results belong in `contingency_outcomes`.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `contingency_id` | `Dictionary(Int32, Utf8)` | required | Unique name for this contingency, e.g. `BRANCH_L123`. |
| `elements` | `List<Struct>` | required | The set of equipment taken out of service **at once**. |
| `tpl_category` | `Dictionary(Int32, Utf8)` | nullable | Optional NERC-oriented annotation: `P1`…`P7` / `unspecified`. Null = untagged, not invalid. Structural meaning stays element count / protection / sequences. |
| `reserved` | `Boolean` | nullable | `true` = never-trim; `false` = not reserved; **null** = infer from `protection_contingencies` / study list. |

Each outage record inside `elements` has:

| Field | What it means |
|---|---|
| `element_type` | What kind of outage: `branch_outage`, `gen_trip` (canonical; `generator_trip` is a reader alias normalized on write), `load_shed`, `shunt_switch`, `split_bus`, or `protection_event` (v0.11.0+, protection detail lives in the matching `protection_contingencies` row). |
| `branch_id` | For branch outages: which branch. |
| `bus_id` | For bus outages or generation trips: which bus. |
| `gen_id` | String label for a generation trip. Prefer `generators.mrid` when present; else a deterministic synthetic such as `{bus_id}:{name}`. There is no `generators.id`. For an unambiguous apply path also set `equipment_kind=generator` and `equipment_id` to the decimal `generators.generator_id`. |
| `load_id` | For load shed: the specific load ID. |
| `amount_mw` | For load shed: how many MW are shed. |
| `status_change` | True = the equipment changes from in-service to out-of-service. |
| `equipment_kind`, `equipment_id` | Generic equipment identity for switch or split-bus type outages that do not map cleanly to a branch/gen/load ID. |

### `interfaces`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `interface_id` | `Int32` | required | Integer identifier. |
| `name` | `Dictionary(Int32, Utf8)` | required | Human-readable flowgate name. |
| `monitored_branches` | `List<Int32>` | required | List of `branch_id` values that make up this interface. |
| `transfer_limit_mw` | `Float64` | required | Maximum allowable MW flow across this interface. |

### `dynamics_models`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | The bus the generator is connected to. |
| `gen_id` | `Dictionary(Int32, Utf8)` | required | String label for the machine. Prefer `generators.mrid` when present; else a deterministic synthetic such as `{bus_id}:{name}`. Does **not** join to a `generators.id` column (there is none). |
| `model_type` | `Dictionary(Int32, Utf8)` | required | String name of the dynamic model, e.g. `GENROU`, `GENCLS`, `SYNC_MACHINE_EQ`, or a custom namespaced type like `raptrix.smart_valve.v1`. |
| `params` | `Map<Utf8, Float64>` | required | Numeric parameters and provenance. Positional keys start at `p1`; use the locked dictionary vocabulary. |
| `perc1_params` | `Struct` | nullable | Six typed PERC1 parameters for voltage and frequency response, reactive ceiling, recovery rate and support times. |
| `classical_params` | `Struct` | nullable | Optional struct `{H, D, xd_prime, mbase_mva}` for classical first-swing machines. Prefer these fields over the same keys in `params` when both are present. |

### `dc_converters`

Required table **19**, with no feature flag. If there is no terminal data, keep the full table at zero rows. A detailed two-terminal line normally has a rectifier and an inverter. Each `(dc_line_id, role)` must be unique, match the corresponding bus and agree with the line technology. At most one end can be metered; both false means unknown.

For LCC, the ideal voltage-dependent Q calculation needs bridge count, AC base, transformer ratio and tap. Do not substitute 1 for missing inputs. Leave the eight VSC fields starting at `ac_control` null. For VSC, interpret `ac_setpoint` according to the selected control.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `dc_line_id` | `Int32` | required | Line this end belongs to. |
| `bus_id` | `Int32` | required | AC terminal. Rectifier matches `from_bus_id`. Inverter matches `to_bus_id`. |
| `role` | `Utf8` | required | `rectifier` or `inverter`. |
| `converter_kind` | `Utf8` | required | `lcc` or `vsc`. Must match `dc_lines_2w.converter_type`. |
| `n_bridges` | `Int32` | nullable | LCC bridge count, 1 through 12. Q(V) input. |
| `ebas_kv` | `Float64` | nullable | Commutating-transformer AC base, kV. Q(V) input. |
| `tr` | `Float64` | nullable | Transformer ratio. Q(V) input. |
| `tap` | `Float64` | nullable | Operating tap. Q(V) input. |
| `tap_min` | `Float64` | nullable | Lower bound on the converter transformer tap. |
| `tap_max` | `Float64` | nullable | Upper bound on the converter transformer tap. |
| `xc_ohm` | `Float64` | nullable | Commutating reactance in ohms. |
| `alpha_deg` | `Float64` | nullable | Firing angle in degrees. |
| `gamma_deg` | `Float64` | nullable | Extinction angle in degrees. |
| `is_meter_end` | `Boolean` | required | True on the end named by the meter flag. Does not move `p_setpoint_mw`. |
| `ac_control` | `Utf8` | nullable | VSC: `v_ac` or `q`. Null for LCC. |
| `ac_setpoint` | `Float64` | nullable | VSC AC voltage setpoint in pu, or Q setpoint in Mvar. |
| `q_min_mvar` | `Float64` | nullable | Lower VSC reactive limit in Mvar. |
| `q_max_mvar` | `Float64` | nullable | Upper VSC reactive limit in Mvar. |
| `s_max_mva` | `Float64` | nullable | VSC apparent power rating in MVA. |
| `i_max_ka` | `Float64` | nullable | VSC current rating in kA. |
| `loss_const_mw` | `Float64` | nullable | Constant VSC loss in MW, separate from line resistance. |
| `loss_i_mw_per_ka` | `Float64` | nullable | Current-dependent VSC loss coefficient in MW per kA. |

## Optional table fields

### `node_breaker_detail`

This table, `switch_detail` and `connectivity_nodes` describe switches and their terminals. `connectivity_groups` is a separate optional mapping back from the reduced buses.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `switch_id` | `Dictionary(Int32, Utf8)` | required | Stable switch key shared by the switch detail tables. |
| `switch_type` | `Dictionary(Int32, Utf8)` | required | Equipment class, such as breaker or disconnector. |
| `from_bus_id` | `Int32` | nullable | Terminal bus in stored order. |
| `to_bus_id` | `Int32` | nullable | Terminal bus in stored order. |
| `connectivity_node_a` | `Dictionary(Int32, Utf8)` | nullable | Connectivity node on the first side of the switch. |
| `connectivity_node_b` | `Dictionary(Int32, Utf8)` | nullable | Connectivity node on the second side of the switch. |
| `is_open` | `Boolean` | nullable | True if currently open. |
| `normal_open` | `Boolean` | nullable | True if normally open; distinct from present state. |
| `status` | `Boolean` | nullable | True when in service. |

### `switch_detail`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `switch_id` | `Dictionary(Int32, Utf8)` | required | Stable switch key shared by the switch detail tables. |
| `name` | `Dictionary(Int32, Utf8)` | nullable | Display name. |
| `switch_type` | `Dictionary(Int32, Utf8)` | required | Equipment class, such as breaker or disconnector. |
| `is_open` | `Boolean` | nullable | True if currently open. |
| `normal_open` | `Boolean` | nullable | True if normally open; distinct from present state. |
| `retained` | `Boolean` | nullable | Whether this switch is retained in the reduced topology. |

### `connectivity_nodes`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `connectivity_node_mrid` | `Dictionary(Int32, Utf8)` | required | Stable identifier of a physical connection point. |
| `topological_node_mrid` | `Dictionary(Int32, Utf8)` | nullable | Identifier of the topological node containing this point. |
| `bus_id` | `Int32` | nullable | Connected bus ID. |

### `diagram_objects`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `element_id` | `Utf8` | required | RPF-resolved layout key in namespaced form such as `bus:1`, `branch:1`, `generator:G1`, `fixed_shunt:SH1`, `breaker:BR1`, or `connectivity_node:CN1`. |
| `element_type` | `Utf8` | required | Allowed values currently emitted by this writer include `bus`, `branch`, `generator`, `load`, `fixed_shunt`, `breaker`, and `connectivity_node`. |
| `diagram_id` | `Utf8` | required | Named diagram view aligned with `cim:Diagram.name`; writers should prefer `overview` for the full-system one-line and use area/substation names for detail views. |
| `rotation` | `Float32` | nullable | Clockwise rotation in degrees; null should be interpreted as zero. |
| `visible` | `Boolean` | required | Whether the element is visible in the named diagram. |
| `draw_order` | `Int32` | nullable | Z-order / drawing order; null should be interpreted as zero. |

### `diagram_points`

Match `(diagram_id, element_id)` to its diagram object. Keep points in `seq` order and preserve source coordinates, including bends. These coordinates are not latitude and longitude.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `element_id` | `Utf8` | required | Foreign key to `diagram_objects.element_id`. |
| `diagram_id` | `Utf8` | required | Foreign key to `diagram_objects.diagram_id`. |
| `seq` | `Int32` | required | Point ordering key aligned with IEC 61970-453 `DiagramObjectPoint.sequenceNumber`. |
| `x` | `Float64` | required | Viewer-space X coordinate. |
| `y` | `Float64` | required | Viewer-space Y coordinate. |

### `buses_solved`

Check `provenance` before interpreting voltages: `seed_only` rows are initial values, not evidence of a solve. The effective bus type may differ from the scheduled type.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Foreign key into `buses`. |
| `v_mag_pu` | `Float64` | nullable | Solved voltage magnitude in per-unit. |
| `v_ang_deg` | `Float64` | nullable | Solved voltage angle in degrees. |
| `p_inj_pu` | `Float64` | nullable | Net active power injection at this bus in per-unit (generation minus load). |
| `q_inj_pu` | `Float64` | nullable | Net reactive power injection at this bus in per-unit. |
| `bus_type_solved` | `Dictionary(Int32, Utf8)` | nullable | Effective `PQ`, `PV` or `Slack` type. A reactive limit can change a planned PV bus to PQ. |
| `provenance` | `Dictionary(Int32, Utf8)` | nullable | Origin of this row, not the solver version. |

### `generators_solved`

Actual output may differ from `generators.p_sched_mw` and `generators.q_sched_mvar`. Match `(bus_id, id)` to the generator bus and a stable machine label: prefer nonblank `generators.mrid`, otherwise use a deterministic unique label such as `"{bus_id}:{name}"`. Use the same label for `dynamics_models.gen_id` and contingency `gen_id`. The integer `generator_id` is the planning key, not this string label.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Foreign key into `buses`. |
| `id` | `Dictionary(Int32, Utf8)` | required | Required machine label. Join on `(bus_id, id)` using the label derived for each generator. |
| `p_actual_pu` | `Float64` | nullable | Actual active power output at convergence in per-unit. |
| `q_actual_pu` | `Float64` | nullable | Actual reactive power output at convergence in per-unit. |
| `p_mw` | `Float64` | nullable | Actual active power output at convergence in MW (`= p_actual_pu × base_mva`). Provided for solver-native unit convenience. |
| `q_mvar` | `Float64` | nullable | Actual reactive output in Mvar (`q_actual_pu` times `base_mva`). |
| `status` | `Boolean` | nullable | In-service status at solve time. A generator may be in service in the planning case but excluded by the solver's unit commitment logic; this field captures that distinction. Null means unknown. |
| `pv_to_pq` | `Boolean` | nullable | Whether the unit's bus switched from PV to PQ during the solve. |
| `provenance` | `Dictionary(Int32, Utf8)` | nullable | Origin of this row, not the solver version. |

### `switched_shunts_solved`

Carry forward the original parent ID, including synthetic IDs. A bus alone cannot distinguish multiple shunts. Read actual positions only when `rpf.solver.solved_shunt_state_presence = actual_solved`.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Foreign key into `switched_shunts`. |
| `shunt_id` | `Dictionary(Int32, Utf8)` | required | Required parent ID copied from `switched_shunts.shunt_id`. |
| `current_step_solved` | `Int32` | nullable | Energized step index after Newton-Raphson convergence (1-indexed). Maps to `switched_shunts.b_steps[current_step_solved - 1]`. |
| `b_pu_solved` | `Float64` | nullable | Total solved susceptance in pu. |
| `provenance` | `Dictionary(Int32, Utf8)` | nullable | Origin of this row, not the solver version. |

### `facts_devices`

This is the sole source of FACTS inputs. Keep separate devices even when they share a target. Do not guess a circuit from an unordered bus pair on a parallel corridor. Keep transformer tap control on the transformer and realized device effects in `facts_solved`.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `device_id` | `Dictionary(Int32, Utf8)` | required | Unique FACTS device identity. |
| `branch_id` | `Int32` | nullable | Target branch for a series device; null for a bus-coupled device. |
| `bus_id` | `Int32` | nullable | Target bus for a bus-coupled device. |
| `device_type` | `Dictionary(Int32, Utf8)` | required | Technology token, e.g. `smartvalve`. |
| `status` | `Boolean` | required | True when in service. |
| `control_mode` | `Dictionary(Int32, Utf8)` | nullable | Strategy, e.g. `series_impedance`, `phase_shift`, `voltage_injection` or `bypass`. |
| `target_flow_mw` | `Float64` | nullable | Desired real power transfer in MW. |
| `x_min_pu` | `Float64` | nullable | Lower bound on series reactance in pu. |
| `x_max_pu` | `Float64` | nullable | Upper bound on series reactance in pu. |
| `voltage_injection_mag_pu` | `Float64` | nullable | Requested injection magnitude in pu. |
| `voltage_injection_angle_deg` | `Float64` | nullable | Requested injection angle in degrees. |
| `response_time_ms` | `Float64` | nullable | Device response time in milliseconds. |
| `rating_mva` | `Float64` | nullable | Apparent power rating in MVA. |
| `dynamics_model_ref` | `Dictionary(Int32, Utf8)` | nullable | Associated dynamic model reference. |
| `params` | `Map<Utf8, Float64>` | nullable | Additional numeric parameters. |
| `name` | `Dictionary(Int32, Utf8)` | nullable | Display name. |

### `facts_solved`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `device_id` | `Dictionary(Int32, Utf8)` | required | Link to `facts_devices.device_id`. |
| `effective_x_pu` | `Float64` | nullable | Series reactance realized in the solve, in pu. |
| `injected_voltage_mag_pu` | `Float64` | nullable | Realized injection magnitude in pu. |
| `injected_voltage_angle_deg` | `Float64` | nullable | Realized injection angle in degrees. |
| `p_effect_mw` | `Float64` | nullable | Active power effect in MW. |
| `q_effect_mvar` | `Float64` | nullable | Reactive power effect in Mvar. |
| `status` | `Boolean` | nullable | True when in service. |

### `protection_contingencies`

Use `rpf.protection.fidelity` to distinguish `logical` (default), `breaker_level` and `mixed` descriptions. Join events to contingency definitions; use `tripped_elements` for the actual simultaneous outage set.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `contingency_id` | `Dictionary(Int32, Utf8)` | required | Links to the matching `contingencies` row. |
| `protection_group_id` | `Dictionary(Int32, Utf8)` | required | Stable identifier of the protection scheme/group. |
| `name` | `Utf8` | nullable | Human-readable label. |
| `scheme_type` | `Dictionary(Int32, Utf8)` | required | Kind of protection action: `breaker_failure`, `stuck_breaker`, `relay_misoperation`, `bus_differential`, `zone_protection`, `line_protection`, `transfer_trip`, `sympathetic_trip`, `auto_reclose`, or any other token. |
| `initiating_equipment_kind` | `Dictionary(Int32, Utf8)` | nullable | Class of equipment that triggered the event. |
| `initiating_equipment_id` | `Dictionary(Int32, Utf8)` | nullable | Identifier of the triggering equipment. |
| `tripped_elements` | `List<Struct>` | required | The resulting outage set — same record shape as `contingencies.elements`, so the same multi-element logic applies. |
| `sequence` | `List<Struct>` | nullable | Optional ordered/timed steps (`step`, `delay_ms`, `equipment_kind`, `equipment_id`) for automatic sequences. |
| `topology_change_id` | `Int32` | nullable | Links to the `topology_changes` row describing the resulting topology, if any. |
| `data_confidence` | `Dictionary(Int32, Utf8)` | required | How trustworthy the outage set is: `modeled`, `inferred`, or `assumed`. |
| `breaker_ids` | `List<Utf8>` | nullable | Optional breaker/switch IDs (joining `switch_detail` / `node_breaker_detail`) for breaker-level refinement. |
| `params` | `Map<Utf8, Float64>` | nullable | Extensible numeric parameters. |

### `topology_changes`

These are post-event deltas. Resolve every non-null `protection_contingencies.topology_change_id` here. Baseline upgrade records use `model_upgrade_audit` instead.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `topology_change_id` | `Int32` | required | Primary key. |
| `contingency_id` | `Dictionary(Int32, Utf8)` | nullable | The contingency that produced the change. |
| `change_type` | `Dictionary(Int32, Utf8)` | required | Open vocabulary, e.g. `bus_split`, `island_formation`, `substation_isolation`, `partial_isolation` or `element_isolation`. |
| `affected_bus_ids` | `List<Int32>` | required | Buses involved in the change. |
| `resulting_islands` | `List<Struct>` | nullable | Islands formed (`island_index`, `bus_ids`, `energized`). |
| `isolated_element_count` | `Int32` | nullable | How many elements were de-energized. |
| `summary` | `Utf8` | nullable | Operator-readable narrative. |
| `provenance` | `Dictionary(Int32, Utf8)` | nullable | `declared` for planning intent or `solved` for a solver-derived delta. |
| `params` | `Map<Utf8, Float64>` | nullable | Extensible numeric parameters. |

### `remedial_action_schemes`

Executable RAS/SPS definitions use `rpf.ras.schema_mode = canonical_v12`. Read arming and trigger conditions separately from the ordered actions. An empty table cannot justify a feature claim.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `ras_id` | `Dictionary(Int32, Utf8)` | required | Stable remedial action scheme key. |
| `name` | `Utf8` | nullable | Display name. |
| `authority` | `Utf8` | nullable | Organization responsible for the scheme. |
| `model_version` | `Utf8` | nullable | Revision of the scheme definition. |
| `enabled` | `Boolean` | required | Whether the scheme can operate. |
| `arming_window` | `Struct` | nullable | Initial armed state, delays and operation cap. |
| `arming_filters` | `List<Struct>` | nullable | Select model targets for arming checks. |
| `arming_conditions` | `List<Struct>` | nullable | Tests that must hold for the scheme to arm. |
| `trigger_filters` | `List<Struct>` | nullable | Select model targets for trigger checks. |
| `trigger_conditions` | `List<Struct>` | required | Tests that initiate action when armed. |
| `sequence_steps` | `List<Struct>` | required | Ordered actions with timing, priority, merit order and rollback policy. |
| `remedial_action` | `Dictionary(Int32, Utf8)` | nullable | Action classification or label. |
| `scheme_kind` | `Dictionary(Int32, Utf8)` | nullable | Category of protection or remedial scheme. |
| `remedial_action_elements` | `List<Struct>` | nullable | Explicit actions with equipment targets and amounts. |
| `applicable_contingency_ids` | `List<Utf8>` | nullable | Definitions in `contingencies` to which the scheme applies. |
| `notes` | `Utf8` | nullable | Human-readable scheme context. |
| `data_confidence` | `Dictionary(Int32, Utf8)` | required | Confidence in how the scheme was modeled. |
| `params` | `Map<Utf8, Float64>` | nullable | Additional numeric parameters. |

### `contingency_island_analysis`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `contingency_id` | `Dictionary(Int32, Utf8)` | required | Reference to `contingencies.contingency_id`. |
| `classification` | `Dictionary(Int32, Utf8)` | nullable | Island or topology classification. |
| `filter_reason` | `Dictionary(Int32, Utf8)` | nullable | Why an event was selected or excluded. |
| `island_load_mw` | `Float64` | nullable | Active demand on the island in MW. |
| `island_gen_mw` | `Float64` | nullable | Active generation on the island in MW. |
| `bus_count` | `Int32` | nullable | Number of buses in the island. |
| `max_kv` | `Float64` | nullable | Highest nominal voltage on the island, in kV. |
| `is_main_island` | `Boolean` | nullable | Whether this is the main island. |
| `excluded_from_events` | `Boolean` | nullable | True if the filter excluded the event. |
| `params_snapshot_json` | `Utf8` | nullable | JSON record of the filtering parameters used. |

### `computational_load_profiles`

Power fields use physical MW. When `metadata.computational_load_mode` is true, supply at least one row and identify exactly one bus or load per row. Separate what the facility does (transfer curves) from what it must withstand (ride-through requirements). See the [research notes](V0131_VOLTAGE_TRANSFER_CURVE_RESEARCH.md) for the original field rationale.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | nullable | Bus for a bus-level profile; null for a load-level profile. |
| `load_id` | `Dictionary(Int32, Utf8)` | nullable | Load for a load-level profile; null for a bus-level profile. |
| `seasonal_envelope` | `List<Struct>` | nullable | Seasonal minimum and maximum MW and power factor. |
| `buildout_schedule` | `List<Struct>` | nullable | Projected MW by year. |
| `ramp_rate_up_mw_per_min` | `Float32` | nullable | Demand increase rate in MW per minute. |
| `ramp_rate_down_mw_per_min` | `Float32` | nullable | Demand decrease rate in MW per minute. |
| `it_load_percent` | `Float32` | nullable | IT share on a 0-100 percent scale. |
| `non_it_load_percent` | `Float32` | nullable | Non-IT share on a 0-100 percent scale. |
| `it_allocation_mode` | `Dictionary(Int32, Utf8)` | nullable | How IT demand is assigned across the facility. |
| `ups_config` | `Map<Utf8, Float64>` | nullable | Numeric settings for the uninterruptible power supply. |
| `pcc_relay_settings` | `Map<Utf8, Float64>` | nullable | Relay settings at the point of common coupling. |
| `onsite_gen_bess_mw` | `Float32` | nullable | Onsite generation or battery capacity in MW. |
| `onsite_gen_parallel` | `Boolean` | nullable | Whether onsite generation operates in parallel with the grid. |
| `bess_ramp_rate_mw_per_min` | `Float32` | nullable | Battery ramp rate in MW per minute. |
| `facility_use_case_percent` | `Map<Utf8, Float64>` | nullable | Percentage by facility use case. |
| `mrid` | `Utf8` | nullable | Source identity of the modeled facility. |
| `poi_name` | `Utf8` | nullable | Name of the point of interconnection. |
| `facility_class` | `Dictionary(Int32, Utf8)` | nullable | Closed set: `cloud_storage` \| `ai_hpc` \| `crypto` \| `mixed` \| `other`. |
| `priority` | `Int32` | nullable | Ranking 1–5 for candidate selection (1 = highest). Null = lowest priority. |
| `max_step_drop_mw` | `Float32` | nullable | Maximum single-step MW drop considered for studies. |
| `trip_study_percentiles` | `List<Float32>` | nullable | List of **0–100 percentage points** (e.g. 60, 100) — not 0–1 fractions. Null/empty means the case file did not auto-generate percentiles; consumers may apply their own study defaults. |
| `common_mode_group` | `Utf8` | nullable | Shared label for sites exposed to correlated transfer or trip. |
| `voltage_sensitivity_hint` | `Float32` | nullable | Optional voltage sensitivity for screening. |
| `transfer_to_backup_threshold_pu` | `Float32` | nullable | Scalar voltage threshold for backup transfer in pu. |
| `transfer_delay_ms` | `Float32` | nullable | Delay before transfer, in milliseconds. |
| `reconnection_criteria` | `Map<Utf8, Float64>` | nullable | Additional numeric criteria for returning to grid service. |
| `ride_through_capability` | `Map<Utf8, Float64>` | nullable | Numeric facility capability settings, distinct from requirements. |
| `voltage_transfer_curve` | `List<Struct>` | nullable | Typed multi-stage `(V,t)` transfer envelope: list of `{v_pu, t_ms, polarity, action, mw_fraction?, load_class?}`. Null/empty → legacy scalar threshold. |
| `disturbance_counter` | `Struct` | nullable | Parameters for a rolling disturbance window and optional latch. |
| `reconnection_params` | `Struct` | nullable | Typed reconnection (`v_recover_pu`, `delay_ms`, `ramp_mw_per_min`, `manual_reset_required`). Also `restore_fraction` in (0, 1] and `restore_time_s` (seconds), both null or both set. Not percentage points. Opaque `reconnection_criteria` map retained. |
| `voltage_measurement` | `Struct` | nullable | Measurement basis, filter time constant, location and reset hysteresis. |
| `protection_settings_provenance` | `Struct` | nullable | Source (`site_verified`, `oem_default`, `study_assumption`), profile ID and UTC `effective_date`. |
| `frequency_transfer_curve` | `List<Struct>` | nullable | Facility frequency stages `{f_hz, t_ms, polarity, action, mw_fraction?, load_class?}`. Same actions as the voltage curve. |
| `ride_through_requirement` | `Struct` | nullable | Must-remain-connected voltage and frequency bands. Separate from the facility transfer curves. |
| `it_pe_fraction` | `Float64` | nullable | Share of facility MW that is IT or power electronics, from 0 to 1. This is not the 0–100 `it_load_percent` scale. |
| `cooling_fraction` | `Float64` | nullable | Share of facility MW that is cooling, from 0 to 1. With `it_pe_fraction`, the two shares must add up to at most 1. |
| `cooling_trip_v_pu` | `Float64` | nullable | Voltage, in pu, below which a compliant site excludes cooling from the 90% recovery target. A documented deep-sag reference is 0.35 pu. The file does not compute the recovery. |
| `multi_sag_count` | `UInt8` | nullable | Stated number of sags the site can withstand, not a runtime count. |
| `multi_sag_window_s` | `Float64` | nullable | Window for the stated number of sags, in seconds. |
| `envelope_preset` | `Utf8` | nullable | Open string tag. No curve is stored in the tag. Reference tags: `nerc_prc_029_2026`, `pjm_att_d2_2026`, `ercot_nogrr_282_2026`, `wecc_llb_2026`. A custom tag is valid. An unrecognized tag is a warning, not a rejected file. The list lives in `KNOWN_ENVELOPE_PRESETS`. |
| `model_verified_utc` | `Timestamp(Microsecond, UTC)` | nullable | Verification instant in UTC microseconds, null if unknown. |
| `qualified_change_pending` | `Boolean` | nullable | True when a qualified change is still pending, so consumers do not treat the site as verified. |

### `contingency_sequences`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `sequence_id` | `Dictionary(Int32, Utf8)` | required | Unique identifier for an ordered contingency pair. |
| `primary_contingency_id` | `Dictionary(Int32, Utf8)` | required | FK to `contingencies.contingency_id`. |
| `secondary_contingency_id` | `Dictionary(Int32, Utf8)` | required | FK to `contingencies.contingency_id`; MUST differ from primary. |
| `intervening_window_min` | `Int32` | nullable | Adjustment window in minutes; null leaves the choice to the consumer. |
| `tpl_category` | `Dictionary(Int32, Utf8)` | nullable | Usually `P3` or `P6`. |
| `provenance` | `Dictionary(Int32, Utf8)` | nullable | Source: `planner_file`, `ems_export`, `rpf` or `autonomous`. |

### `facility_memberships`

The converter writes at most one sparse row per `(equipment_kind, equipment_id)`. Use the exact plural table name. Prefer the trimmed nonblank target mRID. Without one, use decimal `branch_id` for `branches`, decimal `line_id` for `multi_section_lines`, `"{from_bus_id}:{to_bus_id}:{ckt.trim()}"` for `transformers_2w` or `"{bus_h_id}:{bus_m_id}:{bus_l_id}:{ckt.trim()}"` for `transformers_3w`.

Trim surrounding identity whitespace on write and lookup. Keep terminal order, internal spaces, case and leading zeros: circuit `" 01 "` on buses 3 and 8 gives `3:8:01`, not `8:3:01` or `3:8:1`. Reject ambiguous, duplicate or dangling keys, invalid kinds and mismatched mRIDs. Resolve each flag separately: explicit section values (even false) override parent values; otherwise inherit, then leave unknown. Preserve the original overrides when saving.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `equipment_kind` | `Dictionary(Int32, Utf8)` | required | Plural equipment table name, not a generic event token. |
| `equipment_id` | `Utf8` | required | Canonical trimmed identifier within that table. |
| `mrid` | `Utf8` | nullable | Stable equipment mRID when available. |
| `is_secured` | `Boolean` | nullable | Explicitly monitored or required by the operator. |
| `is_bes` | `Boolean` | nullable | Bulk Electric System membership. |
| `is_bps` | `Boolean` | nullable | Broader bulk-power system membership. |
| `is_bptf` | `Boolean` | nullable | Bulk Power Transmission Facilities membership. |
| `tags` | `List<Utf8>` | nullable | Plain strings; preserve null (unknown), `[]` (known empty) and populated lists. |

### `contingency_outcomes`

Solver-owned: one row per evaluated definition, keyed by its unique nonblank `contingency_id`. Only `solved_snapshot` with `actual_solved` can carry these rows. A fresh base solve replaces old outcomes; without fresh rows, drop the old table, feature and row count. Copying a case label is not a new solve.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `contingency_id` | `Dictionary(Int32, Utf8)` | required | Reference to `contingencies.contingency_id`. |
| `risk_score` | `Float64` | nullable | Composite risk score. |
| `cleared_by_reserves` | `Boolean` | nullable | True if contingency was cleared by greedy reserve dispatch. |
| `voltage_collapse_flag` | `Boolean` | nullable | True if voltage collapse was detected. |
| `recovery_possible` | `Boolean` | nullable | True if system recovery is achievable within NERC criteria. |
| `recovery_time_min` | `Float64` | nullable | Estimated recovery time in minutes. |
| `greedy_reserve_summary` | `Utf8` | nullable | Short text description of greedy reserve dispatch actions. |

### `sal_provenance`

Converter-owned, at most one row per case. These ten fields describe baseline lineage and the upgrade run, not the latest base solve.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `baseline_source_case_id` | `Utf8` | nullable | Original case identifier before the baseline upgrade. |
| `original_model_version` | `Utf8` | nullable | Model version of the source case, e.g. `"2026-01"`. |
| `target_baseline_version` | `Utf8` | nullable | Target baseline model version, e.g. `"2026-06"`. |
| `is_sal_enhanced` | `Boolean` | nullable | `true` when SAL enhancement was applied to produce this file. |
| `sal_enhancement_timestamp` | `Timestamp(Microsecond, UTC)` | nullable | Native Arrow UTC timestamp of SAL enhancement. |
| `cim_model_version_used` | `Utf8` | nullable | CIM model version used during the upgrade. |
| `planning_ready` | `Boolean` | nullable | Indicates the case is ready for planning studies after upgrade. |
| `upgrade_summary` | `Utf8` | nullable | Human-readable summary of model upgrades applied. |
| `convergence_time_ms` | `Float64` | nullable | Solver convergence wall time in milliseconds. |
| `convergence_iterations` | `Int32` | nullable | Solver iteration count during upgrade convergence. |

### `model_upgrade_audit`

Converter-owned change history, independent of protection events. A matching key number in `topology_changes` does not imply a relationship.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `topology_change_id` | `Int32` | required | Unique audit key local to this table, not a post-event reference. |
| `change_type` | `Dictionary(Int32, Utf8)` | required | Type of model upgrade or alignment. |
| `affected_bus_ids` | `List<Int32>` | required | Bus IDs affected by the upgrade. |
| `summary` | `Utf8` | nullable | Human-readable description of this change. |
| `params` | `Map<Utf8, Float64>` | nullable | Additional numeric parameters. |
| `change_source` | `Dictionary(Int32, Utf8)` | nullable | Reason or source for the upgrade. |
| `applied_phase` | `Dictionary(Int32, Utf8)` | nullable | Stage in which the change was made. |

### `scenario_context`

Keep forecast uncertainty, commitment source and real-time discovery with the scenario they describe. Use the case fingerprint to join the record, not the source case name.

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `scenario_context_id` | `Int32` | required | Primary key. |
| `case_id` | `Utf8` | required | Links to `metadata.case_fingerprint`. |
| `source_type` | `Utf8` | required | `"real_time"` \| `"hour_ahead_advisory"` \| `"planning_study"`. |
| `priority` | `Utf8` | required | `"critical"` \| `"high"` \| `"medium"` \| `"low"`. |
| `violation_type` | `Utf8` | nullable | E.g. `"voltage_collapse"`, `"q_limit_infeasible"`, `"unrecoverable_n2"`, `"limit_violation"`. |
| `nerc_recovery_status` | `Utf8` | nullable | `"recoverable_15min_lte"` \| `"not_recoverable"` \| `"unknown"`. |
| `recovery_time_min` | `Float64` | nullable | Estimated recovery time in minutes. |
| `cleared_by_reserves` | `Boolean` | nullable | True if cleared by greedy reserve dispatch. |
| `planning_feedback_flag` | `Boolean` | required | True if this case should trigger a planning study review. |
| `planning_assumption_violated` | `Utf8` | nullable | Description of the violated planning assumption. |
| `recommended_action` | `Utf8` | nullable | Operator-readable recommended corrective action. |
| `investigation_summary` | `Utf8` | nullable | Analysis narrative. |
| `load_forecast_error_pct` | `Float64` | nullable | Forecast error contribution for hour-ahead cases. |
| `created_timestamp_utc` | `Timestamp(Microsecond, UTC)` | required | When this context record was created, in UTC microseconds. |
| `params` | `Map<Utf8, Float64>` | nullable | Extensible key/value parameters. |
| `hour_ahead_uncertainty_band` | `Float64` | nullable | Forecast uncertainty in percent; 2 denotes plus or minus 2 percent. |
| `commitment_source` | `Utf8` | nullable | Origin of the commitment, e.g. a day-ahead market or operator plan. |
| `real_time_discovery` | `Boolean` | nullable | True if discovered during live state estimation. |

### `q_limits_solved`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Connected bus ID. |
| `q_net_target_pu` | `Float64` | required | Net reactive target in pu after enforcing limits. |

### `feasibility_certificate_buses`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `bus_id` | `Int32` | required | Connected bus ID. |
| `is_pv` | `Boolean` | nullable | Whether the bus is voltage controlled. |
| `switched_to_pq` | `Boolean` | nullable | Whether the solve changed this bus to PQ control. |
| `q_gen_pu` | `Float64` | nullable | Generated reactive power in pu. |
| `complementarity_ok` | `Boolean` | nullable | Whether the reactive-limit complementarity check passed. |
| `voltage_box_ok` | `Boolean` | nullable | Whether voltage is inside the allowed range. |
| `violation_kind` | `Dictionary(Int32, Utf8)` | nullable | Category of failed constraint. |

### `connectivity_groups`

| Field | Arrow type | Nullability | What it means |
| --- | --- | --- | --- |
| `topological_bus_id` | `Int32` | required | The `bus_id` in the main `buses` table. |
| `topological_node_mrid` | `Dictionary(Int32, Utf8)` | required | The CIM mRID of the TopologicalNode. |
| `connectivity_node_mrids` | `List<Utf8>` | required | List of all ConnectivityNode mRIDs grouped under this bus. |
| `connectivity_count` | `Int32` | required | How many ConnectivityNodes are in this bus. |

## Worked examples

These synthetic examples show logical fields, not serialized IPC. A complete file still includes the other required tables.

### Worked example 0 — a tower (simultaneous two-circuit) outage

Two circuits on one structure are **one** multi-element row, applied simultaneously. This is not sequential N-1-1.

```text
contingencies:
  contingency_id="TOWER_L1_L2"
  elements=[
    {element_type="branch_outage", branch_id=1, status_change=true},
    {element_type="branch_outage", branch_id=2, status_change=true}
  ]
  tpl_category="P7"
  reserved=true
```

### Worked example 1 — a plain single-branch outage (no protection context)

A single line trip needs no protection or post-event table:

```text
contingencies: contingency_id="L_1023_OUT", elements=[ {element_type="branch_outage", branch_id=1023, status_change=true} ]
```

### Worked example 2 — breaker failure that trips multiple elements and splits a bus

A fault on line 1023 with breaker failure at bus 47 clears the whole bus section, dropping two
more elements and splitting the bus:

```text
contingencies:
  contingency_id="BF_BUS47", elements=[ {element_type="protection_event", bus_id=47, status_change=true} ]

protection_contingencies:
  contingency_id="BF_BUS47", protection_group_id="BUS47_BF_ZONE", scheme_type="breaker_failure",
  tripped_elements=[
    {element_type="branch_outage", branch_id=1023, status_change=true},
    {element_type="branch_outage", branch_id=1101, status_change=true},
    {element_type="branch_outage", branch_id=5004, status_change=true}
  ],
  topology_change_id=7, data_confidence="inferred"   # breaker_ids null (logical-only)

topology_changes:
  topology_change_id=7, contingency_id="BF_BUS47", change_type="bus_split",
  affected_bus_ids=[47], resulting_islands=[ {0,[47,48,49],energized=true}, {1,[201],energized=false} ],
  provenance="declared"
```

When a source actually identifies the breakers, `breaker_ids` can refine the logical event and `rpf.protection.fidelity` can be `mixed` or `breaker_level`. Node-breaker detail alone does not establish how a solver recomputes topology.

`protection_contingencies.sequence` (`delay_ms`) is millisecond-scale protection clearing.
It is **not** a TPL P3/P6 intervening window.

### Worked example 3 — sequential N-1-1 (P3-shaped) in `contingency_sequences`

```text
contingencies:
  GEN_1  = one gen_trip element
  LINE_2 = one branch_outage element

contingency_sequences:
  sequence_id="SEQ_P3_1"
  primary_contingency_id="GEN_1"
  secondary_contingency_id="LINE_2"
  intervening_window_min=30
  tpl_category="P3"
  provenance="planner_file"
```

Prefer single-element endpoints. A multi-element endpoint applies all its elements simultaneously.

## How to check a file is valid

1. Check version stamps, all 19 required tables and the exact ordered fields within every known table. Match root columns by name; only writers must use the canonical root order.
2. Validate each table's non-null prefix against its logical count. Reject internal gaps, orphan counts, incomplete groups and feature claims for empty or absent groups.
3. Check case mode, provenance, optional dependencies and decoded identities. Validate contingency references, shunts, DC terminals and membership targets after filtering or merging.
4. When saving solver output, preserve converter tables, unknown extensions and shared metadata. Recompute flags and counts, then check the result against the [parser checklist](schema-contract.md#parser-author-checklist).

## Reading an RPF file with Python

This example inspects bus data in a single-batch writer output. It checks padding for the selected tables, not the full contract.

```python
import pyarrow as pa
import pyarrow.ipc as ipc


def logical_table(batch, metadata, name):
    index = batch.schema.get_field_index(name)
    if index < 0:
        raise ValueError(f"Missing or duplicate table: {name}")
    root = batch.column(index)
    count = int(metadata[f"rpf.rows.{name}".encode()])
    if count != len(root) - root.null_count or root.slice(0, count).null_count:
        raise ValueError(f"Invalid row count or padding: {name}")
    return pa.RecordBatch.from_struct_array(root.slice(0, count))


with ipc.open_file("case.rpf") as reader:
    if reader.num_record_batches != 1:
        raise ValueError("This example expects one root batch")
    meta = reader.schema.metadata or {}
    keys = (b"rpf_version", b"raptrix.version")
    stamp = meta.get(keys[0], meta.get(keys[1]))
    if stamp not in (b"v0.14.7", b"0.14.7"):
        raise ValueError("Unsupported or missing RPF version")
    for source in (meta, reader.metadata or {}):
        if any(source[key] != stamp for key in keys if key in source):
            raise ValueError("Conflicting RPF stamps")
    batch = reader.get_batch(0)
    print("Buses:", logical_table(batch, meta, "buses").num_rows)
    if meta[b"rpf.solved_state_presence"] == b"actual_solved":
        print("Solved buses:", logical_table(batch, meta, "buses_solved").num_rows)
```

*Copyright (c) 2026 Raptrix Power — MPL 2.0*
