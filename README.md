<!--
Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power
Copyright (c) 2026 Raptrix Power
-->

# raptrix-cim-rs

raptrix-cim-rs — a high-performance zero-copy Rust implementation of IEC 61970 CIM (CGMES 3.0+)
optimized for solver-ready RPF interchange.

We close the physics gap — planning to real time.

Part of the Raptrix Suite ecosystem. For production-scale grids, see [Raptrix commercial products](https://raptrixpower.com).

Related repositories:

- [raptrix-psse-rs](https://github.com/RaptrixPowerFlow/raptrix-psse-rs) - Unlimited-size PSS/E to RPF converter
- [raptrix-studio](https://github.com/RaptrixPowerFlow/raptrix-studio) - Free unlimited RPF viewer/editor
- [RaptrixPowerFlow organization](https://github.com/RaptrixPowerFlow/) - Full open converter suite

Quick start:

```bash
cargo run --release -- convert --input-dir cgmes_case/ --output case.rpf
```

**Upgrading?** This checkout targets RPF `v0.14.7` only. [Re-emit older cases](MIGRATION.md) from their authoritative inputs. Changing the version stamp does not migrate the data.

## Precompiled Releases

Choose a binary that supports your case format. Build from this checkout to test the candidate before matching binaries are published.

- Latest binaries: [GitHub Releases](https://github.com/RaptrixPowerFlow/raptrix-cim-rs/releases)
- Current release targets: Windows x86_64, Linux x86_64, macOS arm64 (Apple Silicon)

![License: MPL-2.0](https://img.shields.io/badge/License-MPL%202.0-brightgreen.svg)
MPL 2.0 - free to use, modify, and distribute.

Production-grid usage is supported through the commercial Raptrix core platform: [raptrix-core](https://github.com/RaptrixPowerFlow/raptrix-core).

Enterprise and academic inquiries: contact us via [Raptrix website](https://www.raptrixpowerflow.com/) or [RaptrixPowerFlow on GitHub](https://github.com/RaptrixPowerFlow/).

## Why RPF? The open interchange for power-flow cases

Power systems already have a rich **network model** language: IEC 61970 CIM / CGMES. That is the right place to describe equipment, connectivity, and profiled planning data. It is not a solver-ready **case** file. A current solved power flow — buses, branches, machines, shunts, a declared planning-vs-solved mode, and the voltages and flows that came out of Newton — is still almost always handed around as a vendor deck.

Those decks are not an open standard:

| Format | What you actually get |
| --- | --- |
| **PSS/E RAW / SAV** | The de-facto US planning interchange. The record layout is intentionally incomplete in public documentation; full fidelity lives in a licensed product. |
| **PSLF EPC** | Same pattern for the WECC / GE stack: a working format if you own the tool, not a public contract you can implement from. |
| **CIM / CGMES RDF/XML** | Open and essential for the **network**. EQ/TP/SV/SSH/DY/DL still have to be joined at runtime. SV can carry a solution, but the payload is not a memory-mapped, version-gated, solver-flat case. |
| **RPF (`.rpf`)** | Open (MPL-2.0), documented, versioned Apache Arrow IPC. One file is the network **and** an optional solved snapshot, plus contingencies, RAS, dynamics hooks, and explicit `case_mode`. Anyone can read or write it with `pyarrow`, this crate, or [raptrix-studio](https://github.com/RaptrixPowerFlow/raptrix-studio). |

There is no better freely specified interchange today for “here is the case I solved” or “here is the case I need you to solve.” If the industry wants reproducible planning-to-real-time handoff without a vendor in the middle, it should treat **RPF as the case interchange** and CIM as the network source — not the other way around, and not RAW or EPC.

| CIM / vendor-deck reality | How RPF solves it |
| --- | --- |
| **Profile joins at runtime are expensive** — EQ/TP/SV/SSH/DY/DL data must be stitched repeatedly before solve-stage workflows | **Single canonical Arrow IPC payload** — profiles are normalized once into deterministic tables, then memory-mapped downstream |
| **Semantic ambiguity across toolchains** — planning vs. solved intent can be unclear and inconsistently encoded | **Explicit case semantics** — `case_mode` and solved-state metadata are first-class, validated contract fields |
| **Operational pipelines inherit vendor friction** — many teams round-trip through legacy vendor workflows before contingency or SCED analysis | **Direct CIM-to-RPF path** — `raptrix-cim-rs` maps IEC 61970 input straight to solver-ready interchange without requiring a PSS/E conversion step |
| **Mixed proprietary/open ecosystems are hard to automate safely** | **Open, typed, versioned contract** — strict schema + metadata validation catches mismatches early and supports deterministic CI |

### Why this is critical

- **Time-to-answer**: remove unnecessary translation hops between planning data and contingency-ready power-flow input.
- **Data integrity**: one canonical contract lowers drift between engineering sources and solver execution payloads.
- **Operational independence**: CIM-first ingestion keeps the path open and reproducible for utilities, ISOs, consultants, and datacenter studies.
- **A public case format**: RAW and EPC will not become that format. RPF already is — documented in this repo, free to implement, and able to carry a live solved state.

In short: this converter takes IEC 61970 CIM exchange data directly into Raptrix Power Interchange (`.rpf`) so power-flow workflows can run without a PSS/E-in-the-middle dependency. Downstream converters do the same from PSS/E and PSLF into the same contract.

Copyright (c) 2026 Raptrix Power

## Workspace Layout

This repository is now a Cargo workspace with two crates:

- `raptrix-cim-rs`: CIM-specific parsing, CGMES profile resolution, row mapping, and the production CLI
- `raptrix-cim-arrow`: shared canonical Arrow schema definitions, metadata constants, root `.rpf` Arrow IPC assembly, and generic `.rpf` inspection helpers

That split lets other converters use the same contract without copying schema or file I/O code.

## Current Capabilities

The regression suite uses public ENTSO-E CGMES v3.0 conformity cases. See the [required regression gate](#required-regression-gate) for release validation.

### CIM-First Positioning (US + EU)

This project is CIM-first and IEC 61970-native for both North American and European workflows:

- **CIM 17+ baseline**: The parser and schema target IEC 61970 CIM classes and RDF/XML profile exchange directly.
- **Public validation corpus**: ENTSO-E CGMES v3.0.3 conformity datasets are used as the canonical public regression corpus.
- **Shared model foundation**: Core ingest architecture is built around IEC 61970 profile families (EQ/TP/SV/SSH/DY/DL).
- **Public-data reality**: ENTSO-E CAS remains the strongest open validation proxy currently available.

### Profile ingest (CGMES 3.0+ only)

| Profile | Coverage |
| --- | --- |
| EQ | Full topology: AC lines, power transformers (2W/3W), synchronous machines, energy consumers, fixed/switched shunts, static VAr compensators, phase tap changers, ratio tap changers, base voltages, substations, voltage levels, terminals, connectivity nodes |
| TP | TopologicalNode bus collapse (default) or ConnectivityNode granularity on demand |
| SV | Solved state: bus voltage angles and magnitudes, branch active/reactive flows |
| SSH | Steady-state hypothesis: generator dispatch, load targets, shunt switching state |
| DY | Dynamics model parameters: GENROU, GENCLS, and SYNC_MACHINE_EQ for synchronous machines |
| DL | IEC 61970-453 diagram layout objects and diagram points |
| GL | Geographical location data for bus coordinates |

Profiles beyond EQ are optional — any subset can be provided and missing profiles are silently skipped.

### Bus resolution modes

| Mode | Flag | Description |
| --- | --- | --- |
| Topological | *(default)* | Bus IDs collapse to TP TopologicalNode for solver interoperability |
| Connectivity detail | `--connectivity-detail` | Granular ConnectivityNode bus mapping; emits optional `connectivity_groups` table |
| Node-breaker | `--node-breaker` | Adds switch-topology detail and available connectivity groups; combine with `--connectivity-detail` for granular buses |

### Output tables (schema contract v0.14.7)

**19 required tables in writer order:** `metadata`, `buses`, `branches`, `multi_section_lines`, `dc_lines_2w`, `generators`, `loads`, `fixed_shunts`, `switched_shunts`, `switched_shunt_banks`, `transformers_2w`, `transformers_3w`, `areas`, `zones`, `owners`, `contingencies`, `interfaces`, `dynamics_models`, `dc_converters`.

`dc_converters` must be present even with zero rows. It has no feature flag. Readers resolve root tables by name and use `rpf.rows.*` to exclude Arrow padding.

**Optional tables across the shared contract:** `convert` produces a planning case. Some tables are supplied by other converters, authoring tools or a solver. Optional features describe actual logical rows, not requested options.

- Connectivity and layout: `connectivity_groups` with `--connectivity-detail` or `--node-breaker` when populated; `node_breaker_detail`, `switch_detail`, `connectivity_nodes` with `--node-breaker`; `diagram_objects`, `diagram_points` from DL unless suppressed with `--no-diagram`.
- Network and study inputs: `facts_devices` (sole FACTS input), `computational_load_profiles`, `facility_memberships` (equipment flags and tags), `scenario_context` (including advisory data).
- Contingencies and protection: `contingency_sequences`, `contingency_island_analysis`, `protection_contingencies`, `topology_changes` (post-event deltas), `remedial_action_schemes` (canonical RAS/SPS).
- Baseline lineage and upgrade records: `sal_provenance`, `model_upgrade_audit`.
- Solver results: `buses_solved`, `generators_solved`, `switched_shunts_solved`, `facts_solved`, `q_limits_solved`, `feasibility_certificate_buses`, `contingency_outcomes`. Keep outcomes out of planning files.

RAS safety note: all public examples in this repository use synthetic demonstration data only. No CEII, utility identifiers, or protected topology data are included.

### Detached island policy

| Policy | Flag | Behavior |
| --- | --- | --- |
| Permissive | `--detached-island-policy permissive` *(default)* | Islands without a slack bus are kept with a warning |
| Strict | `--detached-island-policy strict` | Aborts if any detached island is found |
| Prune | `--detached-island-policy prune-detached` | Silently removes detached islands before writing |

### CGMES v3.0 conformity case examples

| Case | Profiles | Notes |
| --- | --- | --- |
| FullGrid-Merged | EQ + TP | Large multi-TSO assembled case |
| MiniGrid-Merged | EQ + TP | Minimal conformity case |
| SmallGrid-Merged | EQ + TP + DL + GL | Standard small test grid with diagram layout and geographical location |
| RealGrid-Merged | EQ + TP | Representative real-network scale |
| Svedala-Merged | EQ + TP + DL | Swedish TSO reference with diagram layout |
| PowerFlow | EQ + TP + SV + SSH | Explicit power-flow validation case |
| PST Type1 | EQ + TP + SV + SSH + DL | PhaseTapChangerLinear |
| PST Type2 | EQ + TP + SV + SSH + DL | PhaseTapChangerLinear variant |
| PST Type3 | EQ + TP + SV + SSH + DL | PhaseTapChangerTable |

## Data Contract (Locked)

- Canonical source: [raptrix-cim-arrow/src/schema.rs](raptrix-cim-arrow/src/schema.rs)
- Contract policy and semantics: [docs/schema-contract.md](docs/schema-contract.md)
- Plain-English field guide: [docs/rpf-field-guide.md](docs/rpf-field-guide.md)
- Case health inspection model: [docs/rpf-case-health.md](docs/rpf-case-health.md)
- Cross-repo propagation workflow: [docs/release-sync-workflow.md](docs/release-sync-workflow.md)
- **CGMES Ingest Target**: v3.0+ and later only (complete merged profiles; auto-detect and explicit mode supported)

This repository is the source of truth for the RPF file standard. The canonical wire contract lives in `docs/schema-contract.md` and `raptrix-cim-arrow/src/schema.rs`, with `docs/rpf-field-guide.md` as the human-readable companion.

RPF standardization here is intentional: it enables direct CIM-to-powerflow interchange without requiring a PSS/E conversion hop in the critical data path.

### Versioning Policy

The file-format contract is at schema **`v0.14.7`** while the converter crate release is **`0.8.1`**. Both workspace crates move together. Schema numbering is independent.

This is a **breaking pre-freeze exception**. Readers accept only `v0.14.7` or `0.14.7`. Writers always emit `v0.14.7` with one canonical layout per table. No older file, snapshot dialect or type coercion is supported. `v0.15.0` remains reserved for the external freeze.

- Keep per-unit `g_from`, `b_from`, `g_to`, `b_to` on `branches` only, separate from bus shunts and total charging `branches.b_shunt`. Preserve null versus zero and retain inactive end values.
- Use `Dictionary(Int32, Utf8)` for name dictionaries and stable, nonblank `shunt_id` values shared by switched shunts, banks and solved rows. Join by decoded value.
- Timestamps use UTC microseconds, including `computational_load_profiles.model_verified_utc`. Duration units are unchanged.
- See [MIGRATION.md](MIGRATION.md) for identity rules, sidecar ownership and solver patch behavior. See [CHANGELOG.md](CHANGELOG.md) for historical schema versions and their former compatibility policies.

Run `./scripts/sync-versions.ps1 -Check` to check version consistency. For a version bump, follow the [release workflow](docs/release-sync-workflow.md) so the previous changelog entry stays intact.

For third-party implementers, [docs/schema-contract.md](docs/schema-contract.md) is the authoritative reader/writer contract. It now documents the `.rpf` Arrow IPC container layout, canonical root column ordering, row-count metadata trimming rules, optional table detection, and full column/type references needed to build a compatible parser.

Key lock points now documented and enforced:

- deterministic table list and ordering via all_table_schemas()
- strict table lookup via table_schema(name)
- expanded transformer detail (2w and 3w)
- explicit dynamics_models table
- tightened contingencies element payload
- `contingency_outcomes` joined to `contingencies` by `contingency_id`
- shared root Arrow IPC assembly and validation via `raptrix-cim-arrow`

## How It Works

High-level pipeline:

1. Read CGMES EQ RDF/XML text.
2. Extract relevant CIM elements (ACLineSegment, Terminal, EnergyConsumer).
3. Deserialize typed CIM structs with quick-xml + serde.
4. Join line elements with terminal endpoint references.
5. If TP is available, collapse buses from ConnectivityNode to TopologicalNode by default.
6. Optionally emit connectivity_groups detail table for split-bus preservation.
7. Build Arrow arrays and RecordBatch.
8. Write Arrow IPC `.rpf` with Raptrix metadata.

## Design Decisions

- Topological by default: solver-facing bus IDs are collapsed to TP TopologicalNode for interoperability with common power-flow toolchains.
- Connectivity preserved optionally: `--connectivity-detail` keeps granular bus mapping and emits `connectivity_groups` so ML and detailed contingency workflows can reconstruct split-bus structure.
- Optional node-breaker support: `--node-breaker` includes available switch detail and connectivity groups without changing the selected bus resolution.
- Contingency derivation: when switch/open-state data is available, contingency rows are derived from switch state payloads; split-bus `split_bus` placeholder elements are still emitted when TP groups indicate multi-node topological buses.
- Voltage provenance: bus and branch-side nominal kV columns are now emitted when CGMES `BaseVoltage` joins are available, so downstream tools can reason about base voltage without reverse-parsing names.
- Contingency identity: contingency elements now carry generic `equipment_kind` and `equipment_id` fields for switch and split-bus workflows that do not map cleanly to branch/gen/load IDs.
- Nullability policy: preserve unknown optional values as null. Required nominal voltages must be finite and positive.
- Dynamics derivation: when DY profile models are present, `dynamics_models` is populated from DY-linked equipment references and numeric model parameters; when DY is partial, unmatched generators fall back to EQ `SynchronousMachine` parameters (`H`, `xd_prime`, `D`, `mbase_mva`) with inferred `model_type` (`GENROU`, `GENCLS`, or `SYNC_MACHINE_EQ`). If no generator-linked dynamics can be built, a placeholder row is emitted and marked via metadata.
- Dynamics extensibility for Studio: `dynamics_models.model_type` is intentionally open-string so Studio can add new non-CIM models. Use a namespaced identifier such as `raptrix.smart_valve.v1` and keep parameters in `dynamics_models.params` as stable numeric key/value pairs.
- Benchmark note: on SmallGrid-scale datasets this merge substantially reduces bus count versus raw ConnectivityNode granularity and improves solve-stage matrix dimensions.

Contribution guidance:

- Follow the `SynchronousMachine` model/parser pattern when adding new CIM classes.
- Keep zero-copy semantics in hot parsing/mapping paths (`Cow`, borrowed refs, deterministic dense IDs).

Note: `.rpf` Arrow IPC is the locked target profile and the default writer output for this repository.

## Arrow library pin

`.rpf` is an Arrow IPC file. This crate writes it with the Rust `arrow` crate **59.3.0** (`arrow-rs`). The solver in `raptrix-core` reads it with the C++ library inside **PyArrow 25.0.1**. Those are different release trains. 59 is not a newer PyArrow than 25.

Stay on these pins until a reader or writer change requires a move:

| Library | Pinned | Latest as of 2026-11-08 | Why this crate does not take it |
| --- | --- | --- | --- |
| Rust `arrow` | 59.3.0 | 60.1.0 | 60.0 is Parquet encodings, page indexes, and compute-kernel work. IPC file read and write for this schema is unchanged. MSRV rises to 1.88, which this repo already satisfies, but the bump does not make RPF faster. |
| PyArrow / Arrow C++ | 25.0.1 | 26.0.1 | 26.0 deprecates Feather V1 and fixes Parquet readers. Official wheels still compile Parquet into `arrow.dll`. Linking 26 replaces the solver DLL and the compliance hashes. |

There is no `parquet` crate dependency. Raptrix does not read or write Parquet case files. A string `parquet-cpp-arrow version 25.0.1` inside the PyArrow `arrow.dll` is how that wheel identifies its Arrow C++ build. It is not a second product library.

## Historical performance snapshot

These local benchmarks (WSL2 Ubuntu, optimized build, April 23 2026) predate the 19-table contract. They are not results for the current candidate.

Parser fragment throughput (`cargo test --release benchmark_fragment_parse_speed -- --nocapture`):

- `ACLineSegment`: 50,000 parses in 66.283 ms (~754,344 parses/s)
- `EnergyConsumer`: 50,000 parses in 55.156 ms (~906,528 parses/s)

RPF write/read throughput (`cargo test --release benchmark_write_complete_rpf_round_trip -- --ignored --nocapture`):

- 1,000-branch case:
  - Write: 42 ms, 2.54 MiB output, ~23,268 branches/s
  - Read: 18 tables in ~0 ms, ~21,311 tables/s
- 10,000-branch case:
  - Write: 738 ms, 24.60 MiB output, ~13,546 branches/s
  - Read: 18 tables in 4 ms, ~4,443 tables/s

These are local engineering reference numbers, not vendor comparison claims. Use them for regression tracking between commits and release tags.

## Project Layout

- raptrix-cim-arrow/src/schema.rs: table schemas, metadata constants, and schema registry helpers
- raptrix-cim-arrow/src/io.rs: generic root `.rpf` assembly, validation, readback, and summary helpers
- src/models: CIM data structures and traits
- src/parser.rs: parse helpers and EQ-to-branch mapping
- src/rpf_writer.rs: CIM-specific mapping from parsed CGMES content into canonical table batches
- `src/main.rs`: production CLI for CGMES-to-RPF conversion
- `src/test_utils.rs`: test-only path helper for external CGMES data
- `tests/integration_parse.rs`: ignored live-data integration test

### Historical schema notes (v0.8.2–v0.9.1)

These entries describe earlier formats, not current field locations, types or reader rules. Use the [schema contract](docs/schema-contract.md) for implementation.

- v0.9.1 additions:
  - `loads` table: additive nullable ZIP fidelity fields (`p_i_pu`, `q_i_pu`, `p_y_pu`, `q_y_pu`)
- v0.9.0 additions:
  - Removed `ibr_devices` table; IBRs now use `generators.is_ibr = true` + `ibr_subtype`
  - `contingencies` table: 6 new nullable operational-outcome columns
  - `metadata` table: 5 new nullable analysis-readiness fields; `case_mode` now accepts `hour_ahead_advisory`
  - New optional `scenario_context` table for structured analysis context
- v0.8.6 additions:
  - Optional `facts_devices` table for explicit FACTS device identity and control metadata
  - Optional `facts_solved` table for solved FACTS replay semantics
  - FACTS branch control columns and metadata feature flags (`raptrix.features.facts`, `raptrix.features.facts_solved`)
- v0.8.5 additions:
  - Optional `switched_shunts_solved` table for solved shunt switching state round-trip
  - `metadata.slack_bus_id_solved` and `metadata.angle_reference_deg` for explicit solved angle-reference provenance
  - `metadata.solved_shunt_state_presence` for solved shunt-state availability semantics
- v0.8.4 additions (planning-vs-solved semantics):
  - `metadata.case_mode` required — `flat_start_planning` | `warm_start_planning` | `solved_snapshot`
  - `metadata.solved_state_presence` nullable — `actual_solved` | `not_available` | `not_computed`
  - `metadata.solver_version`, `solver_iterations`, `solver_accuracy`, `solver_mode` nullable — only populated for `solved_snapshot` cases
  - Optional `buses_solved` and `generators_solved` tables — only present for `solved_snapshot` cases
  - Hard validation: exporter rejects NaN planning fields; rejects `solved_snapshot` without solver provenance; rejects solver provenance on planning cases
  - See [docs/rpf-field-guide.md](docs/rpf-field-guide.md) for a plain-English explanation of these semantics
- v0.8.3 additions:
  - `switched_shunts.b_init_pu` nullable authoritative initial susceptance per-unit field
  - Readers should prefer `b_init_pu` when present instead of reconstructing from `b_steps + current_step`
- v0.8.2 required additions:
  - `buses.bus_uuid` is required (non-null)
  - `metadata.source_case_id` required
  - `metadata.snapshot_timestamp_utc` required
  - `metadata.case_fingerprint` required
  - `metadata.validation_mode` required (`topology_only` or `solved_ready`)
- Added optional dictionary-encoded `name` columns to:
  - branches
  - generators
  - loads
  - transformers_2w
  - transformers_3w
- Added nullable nominal-kV columns to:
  - buses
  - branches
  - transformers_2w
  - transformers_3w
- Added generic contingency element identity fields:
  - `equipment_kind`
  - `equipment_id`
- Existing `buses.name` remains required and now prioritizes CIM human-readable names with deterministic fallback.

## CLI Usage

On Windows OneDrive checkouts, Cargo artifacts go to `C:\build-cache\cargo\raptrix-cim-rs` (see `.cargo/config.toml`). `C:\toolchains` is for vcpkg/compilers, not crate builds. After clone, run `.\scripts\ensure-cargo-target-dir.ps1`. Do not junction `./target` into the cache — OneDrive follows reparse points. `raptrix-core` CMake finds the cdylib via `cargo metadata`. CI sets `CARGO_TARGET_DIR=target`. To drop debug incremental caches: `.\scripts\ensure-cargo-target-dir.ps1 -PruneDev`.

Build the production CLI in release mode:

- `cargo build --release`

Explicit profile mode:

- `cargo run --release -- convert --eq path/to/case_EQ.xml --tp path/to/case_TP.xml --sv path/to/case_SV.xml --ssh path/to/case_SSH.xml --dy path/to/case_DY.xml --output case.rpf`

Auto-detect mode:

- `cargo run --release -- convert --input-dir cgmes_case/ --output case.rpf`

Optional metadata defaults for mixed-profile or partial datasets:

- `--base-mva <FLOAT>` (default `100.0`)
- `--frequency-hz <FLOAT>` (default `60.0`)
- `--study-name <TEXT>`
- `--timestamp-utc <RFC3339>`

Inspect an existing `.rpf` file:

- `cargo run --release -- view --input case.rpf`

Inspect an existing `.rpf` file with root metadata and feature flags:

- `cargo run --release -- view --input case.rpf --verbose`

The CLI requires `--output` to end with `.rpf`. Auto-detection recursively scans the directory for XML/RDF files and selects the first match for each of `EQ`, `EQBD`, `TP`, `SV`, `SSH`, `DY`, `DL` and `GL` case-insensitively. `EQ` must be present.

## First Working `.rpf` (Generate + View)

Create a first `.rpf` artifact from the SmallGrid case using auto-detect mode:

- `cargo run --release -- convert --input-dir "C:\raptrix-cim-tests\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\v3.0\SmallGrid\SmallGrid-Merged" --output tests/data/external/smallgrid.rpf`

Then inspect table counts and coverage:

- `cargo run --release -- view --input tests/data/external/smallgrid.rpf`

The `view` command prints table-by-table row counts for quick import checks in `raptrix-core` and `raptrix-studio`.

Use `--verbose` when validating interoperability because it also prints the root Arrow IPC metadata entries, including `raptrix.version`, `raptrix.features.node_breaker`, `raptrix.features.contingencies_stub`, `raptrix.features.dynamics_stub`, and `rpf.rows.*` logical row counts used by compliant external parsers.

## `enhance` — edit a current `.rpf` with a JSON spec

Use `enhance` on a `v0.14.7` case to replace computational-load profiles or dynamics rows,
overlay facility memberships or adjust loads. Unedited tables, including sidecars, pass through.
This command neither upgrades old files nor solves the edited case.

- `cargo run --release -- enhance --input case.rpf --spec enhance.json --output case_enhanced.rpf`

Spec shape (see `enhance --help` for the full rule set):

```json
{
  "computational_load_profiles": [
    {
      "bus_id": 110013,
      "facility_class": "ai_hpc",
      "common_mode_group": "ashburn_campus_a",
      "priority": 1,
      "max_step_drop_mw": 800.0,
      "trip_study_percentiles": [60.0, 100.0],
      "transfer_to_backup_threshold_pu": 0.90,
      "transfer_delay_ms": 50.0,
      "poi_name": "Campus A POI 1"
    }
  ],
  "dynamics_models": [
    {
      "bus_id": 1,
      "gen_id": "1",
      "model_type": "GENCLS",
      "params": {},
      "classical_params": { "H": 5.0, "D": 0.0, "xd_prime": 0.25, "mbase_mva": 100.0 }
    }
  ],
  "computational_load_mode": true
}
```

- Any field on `ComputationalLoadProfileRow` may be set by name on a `computational_load_profiles`
  row (`bus_id` **xor** `load_id` is required once `computational_load_mode` resolves `true`).
- Omitting `computational_load_profiles` preserves the input's existing table unchanged; including
  it — even as `[]` — fully replaces it (an empty array clears it).
- Omitting `dynamics_models` preserves the input's existing table unchanged; including it fully
  replaces it. Each row needs `bus_id`, `gen_id`, `model_type`; `params` and `classical_params`
  default to empty/absent.
- Specify `model_verified_utc` as integer microseconds since the Unix epoch in JSON, or leave it null.
- Replacing profiles enables `metadata.computational_load_mode` for a nonempty table and clears it for an empty one. Unrelated edits preserve the input mode. A top-level `computational_load_mode` overrides the default.
- `facility_membership` applies sparse overlays to `facility_memberships`. For example, `{"branch_id":42,"is_bes":false,"tags":[]}` explicitly clears the tag list and leaves other flags unchanged.
- `load_overrides` changes load rows and updates the affected bus injection schedules.

## Library Usage

Use the CIM converter directly from Rust:

```rust
use raptrix_cim_rs::{WriteOptions, write_complete_rpf_with_options};

fn convert_planning(eq_path: &str, output_path: &str) -> anyhow::Result<()> {
    // Default: flat-start planning case — no solved state
    write_complete_rpf_with_options(
        &[eq_path],
        output_path,
        &WriteOptions::default(),
    )?;
    Ok(())
}
```

Use `write_complete_rpf` for the simple one-call form:

```rust
use raptrix_cim_rs::write_complete_rpf;

fn convert(eq_path: &str, output_path: &str) -> anyhow::Result<()> {
  write_complete_rpf(&[eq_path], output_path)
}
```

Use the shared contract crate when building another converter:

```rust
use raptrix_cim_arrow::{all_table_schemas, write_root_rpf, RootWriteOptions};
```

See [MIGRATION.md](MIGRATION.md) for upgrade steps and the [schema contract](docs/schema-contract.md) for table ownership.

## Running in VS Code (Beginner-Friendly)

Open the repository in VS Code, then use Terminal -> New Terminal.

If Windows Application Control (WAC) blocks native test binaries (`os error 4551`), run tests through WSL2:

- `./scripts/test-wsl.ps1 -CargoCommand "test --workspace"`

VS Code task shortcut:

- `Terminal -> Run Task -> Test Workspace (WSL)`

Run all normal tests:

- `cargo test --workspace`

Run parser throughput test with printed rates:

- cargo test benchmark_fragment_parse_speed -- --nocapture

Run live SmallGrid integration test (PowerShell):

1. $env:RAPTRIX_TEST_DATA_ROOT = "C:\raptrix-cim-tests\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\v3.0"
2. cargo test parse_smallgrid_eq_aclinesegment -- --ignored --nocapture

Run CLI in auto-detect mode:

- cargo run --release -- convert --input-dir cgmes_case/ --output case.rpf

Enable `rdf:about` fallback diagnostics only when debugging parser edge cases:

1. `$env:RAPTRIX_LOG_RDF_ABOUT_FALLBACK = "1"`
2. `cargo test --test integration_parse -- --ignored --nocapture`

## Running Automated Validation

The repository includes a standalone pytest validator at `tests/inspect_rpf.py` that:

- runs the CLI to generate a `.rpf` file from SmallGrid EQ input
- checks the canonical root IPC batch (the current contract requires 19 struct columns before any optional tables)
- verifies `raptrix.branding` and `raptrix.version` metadata
- checks bus and branch row counts against source EQ XML topology
- spot-checks first branch `r`/`x` values against EQ XML

Prerequisites:

- `RAPTRIX_TEST_DATA_ROOT` points to the CGMES v3.0 dataset root
- `pyarrow` and `pytest` are available in your Python environment

Run:

- `python -m pytest tests/inspect_rpf.py -q`

If external data is unavailable, the test is skipped. A skip does not satisfy a required release check.

## Required Regression Gate

Every non-trivial parser, mapper, schema, and writer change must run the full
RPF matrix regression before merge. Before using `--clean`, preserve earlier binaries,
inputs, settings, results and goldens separately. Generate fresh cases with the default
ZSTD settings and compare them to the matching reference runs.

One-line Cargo command:

- `cargo rpf-regression -- --data-root C:\raptrix-cim-tests\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\v3.0 --profiles both --clean`

Golden path (authoritative):

- `cargo rpf-regression -- --data-root C:\raptrix-cim-tests\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\v3.0 --profiles release --clean`

If `RAPTRIX_TEST_DATA_ROOT` is already set, `--data-root` can be omitted:

- `cargo rpf-regression -- --profiles release --clean`

Outputs are written to:

- `tests/data/external/results/release`
- `tests/data/external/results/report.md`
- `tests/data/external/results/report.json`

`tests/data/external/results/release` is the canonical golden validation path. Debug output is optional and non-authoritative.

Strict multi-profile check (includes SSH and DY inputs):

- `cargo rpf-regression -- --data-root C:\raptrix-cim-tests\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\v3.0 --profiles both --clean --include-ssh-dy`

Cleanup helper (remove non-canonical debug artifacts):

- `./scripts/clean-rpf-results.ps1`

Interpretation of failures:

- If conversion fails, no `.rpf` is emitted for that run (fail-fast behavior).
- This does **not** indicate a corrupted `.rpf`; it indicates conversion aborted.
- In strict mode, SSH/DY failures indicate profile-ingest coverage gaps and can
  imply missing operational/dynamic context in outputs if those profiles are
  excluded.

## External CGMES Setup

1. Download ENTSO-E CGMES v3.0 test configurations from:
  [ENTSO-E CIM for Grid Models Exchange](https://www.entsoe.eu/data/cim/cim-for-grid-models-exchange/)
2. Unzip to a local path, for example:
   C:\raptrix-cim-tests\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\CGMES_ConformityAssessmentScheme_TestConfigurations_v3-0-3\v3.0
3. Set RAPTRIX_TEST_DATA_ROOT to that v3.0 folder.

Expected SmallGrid EQ location pattern:

- <RAPTRIX_TEST_DATA_ROOT>\SmallGrid\SmallGrid-Merged\SmallGrid_EQ.xml

Without `RAPTRIX_TEST_DATA_ROOT`, explicit live-data validation may be unavailable. Report missing coverage before release.

Redistribution note:

- The ENTSO-E datasets referenced above are external source data and are not redistributed in this repository.
- Keep test datasets local and out of source control to respect source licensing and repository policy.

## Test Data Policy

- tests/data/fixtures: tiny committed XML/JSON snippets only (`.rpf` is gitignored and is never committed)
- tests/data/external: placeholder path for local links or local files
- tests/data/large and data: ignored for large datasets

Large model archives should stay outside the repository.

## Known Limits

- CGMES 2.4.x is not supported; all ingest is CGMES 3.0+ only.
- For multi-TSO cases with separate EQ files, supply a pre-merged EQ profile. `--input-dir` selects only one EQ file across the search tree.
- The writer rejects missing or invalid required nominal-kV values.
- If CGMES metadata is absent, `base_mva` and `frequency_hz` use CLI defaults (100 MVA, 60 Hz); set explicitly for non-60 Hz systems.
- No official back-converter from RPF to PSS/E or other vendor formats; the MPL 2.0 license permits community implementations.

## How To Request New Solver Features

For each requested feature, open a GitHub issue with this checklist:

1. Solver use-case (for example, Newton-Raphson initialization, contingency analysis).
2. Exact required inputs (CGMES profile, fields, cardinality).
3. Exact required outputs (Arrow columns, types, nullability, units).
4. Validation rule examples (range checks, required relationships).
5. Performance target (throughput, max memory, dataset size).
6. Acceptance test dataset (SmallGrid, MiniGrid, or custom).

This format makes implementation deterministic and keeps schema evolution compatible.

## Documentation Index

- [Pipeline and architecture](docs/architecture.md)
- [RPF schema contract](docs/schema-contract.md) and [field guide](docs/rpf-field-guide.md)
- [Migration notes](MIGRATION.md) and [release workflow](docs/release-sync-workflow.md)
- [Roadmap](docs/roadmap.md)
- [Requirements template](docs/requirements-template.md)

## Issue Intake

- .github/ISSUE_TEMPLATE/feature_request.yml
- .github/ISSUE_TEMPLATE/bug_report.yml

When these templates are used consistently, feature requests can be translated
to implementation tasks with much less ambiguity.

## Branding

Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power

Copyright (c) 2026 Raptrix Power

