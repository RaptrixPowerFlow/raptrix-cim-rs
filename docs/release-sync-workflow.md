# Cross-Repo Release Sync Workflow

Raptrix Power maintains the [RPF schema contract](schema-contract.md) and CIM-to-RPF mapping in `raptrix-cim-rs`.

## Current release boundary

Both workspace crates target **0.8.0**. The independent schema version is **v0.14.7**.
Read only `v0.14.7` or `0.14.7`; always write `v0.14.7`. This is a **breaking
pre-freeze exception** to normal schema patch numbering. Reserve `v0.15.0` for the
external freeze. See the [migration guide](../MIGRATION.md) for exact field moves.

Re-emit every older case from authoritative inputs with the default ZSTD settings.
Do not restamp cases, accept legacy layouts, coerce old wire types or add reader
aliases. Preserve older artifacts separately with their matching tools for comparison.

## Prepare and validate locally

Run this process when changing the Arrow contract, mapping, parser, writer, patch
behavior, profile detection, metadata or related documentation.

1. Update `RPF_VERSION`, `SUPPORTED_RPF_VERSIONS` and `BRANDING` in `raptrix-cim-arrow/src/schema.rs`. Align the contract, [field guide](rpf-field-guide.md), both READMEs, migration guide and tests.
2. Insert a new `### Converter release: Crate version …` line in `CHANGELOG.md` **above** the previous one. The helper rewrites only the first matching release line. Verify the previous versions remain intact.
3. Run the following from the workspace root in PowerShell 7. Cargo updates the workspace entries in `Cargo.lock`. The consistency check derives its targets from the root package and `RPF_VERSION`; it does not verify every document or the lockfile.

```powershell
./scripts/sync-versions.ps1 -Version 0.8.0 -SchemaVersion v0.14.7
cargo check --offline --workspace --all-targets
./scripts/sync-versions.ps1 -Check
./scripts/pre-release-check.ps1
```

The offline check needs a populated local dependency cache. Require successful version,
format, compile and test results; inspect the individual commands, not just the final
script message. Verify schema/guide parity and run the [public regression matrix](../README.md#required-regression-gate).
Use only cleared public or synthetic inputs. A skipped required check is not a pass.

## Contract checks

- Emit all 19 required tables in canonical order, with `dc_converters` last before optional tables, even when empty. Drop its feature flag and writer option. Read root tables by name and require the canonical layout for each known table.
- Test both accepted stamp forms and reject conflicting, older and future versions, missing required tables and obsolete snapshot layouts. Check signed name dictionaries, UTC microsecond precision and stable switched-shunt IDs across parent, bank and solved rows.
- Verify `facts_devices` is the sole FACTS input. Keep branch-end admittances in native per unit on branches only, separate from bus shunts and total charging.
- Exercise `facility_memberships`, `contingency_outcomes`, `sal_provenance`, `model_upgrade_audit` and the advisory fields on `scenario_context`. Check joins, case modes and logical counts. Reject stale feature claims, including empty RAS. Test absent and populated optional groups.
- Validate both solver patch inputs. Preserve converter extensions, merge shared metadata and recompute output stamps, counts and features. Verify fresh actual base solves replace or clear outcomes, while metadata-only and seed-only edits do not imply a new solve.

## Downstream qualification

Use the same reproducible local `raptrix-cim-arrow` 0.8.0 candidate throughout.
Record the candidate identity, toolchain, dependency resolution and build settings.
Keep temporary local overrides out of release manifests. Do not depend on an unpublished
tag for local testing. Coordinate final dependency pins and lockfiles separately.

1. Qualify `raptrix-psse-rs`, `raptrix-pslf-rs` and `raptrix-sal-rs` against the shared candidate. Check per-end units, orientation, nulls versus zeros, memberships, stable shunt joins, FACTS and SAL sidecar preservation. Require all three suites before solver qualification.
2. Align `raptrix-core` direct and patched exports and both patch backends. Compare RAW and RPF imports to an independent asymmetric-end reference. Check zero-end controls, terminal flows, outages and restoration against a full rebuild. Validate numerical results and performance on fresh public goldens before continuing.
3. Qualify `raptrix-sentinel`, `raptrix-studio`, `rpf-validator` and `raptrix-test-suite` with the same builds. Exercise conversion, solving, validation, editing, save/reopen, screening and baseline workflows. Verify the binaries and libraries actually loaded.

Preserve references before regenerating any goldens. Compare matched workloads and
settings with repeated release runs. Record accuracy, workload counts, timing variation,
memory and file sizes. Repeat and profile median slowdowns above 3%; this is not a
regression allowance. Block unexplained deltas, missing coverage and confirmed regressions.

## Publication boundary and automatic tags

Before any outbound changes, run the tracked public-safety check and inspect proposed
files, artifacts and release notes locally for restricted data, private paths, ownership,
licenses and third-party attribution. Include the migration requirement, IEC 61970 CIM 17+
baseline, CGMES 3.0+ ingest scope and public ENTSO-E CAS coverage in the release notes.
**Stop for explicit approval of the destinations and release effects.** Local validation
does not authorize a push, pull request, tag, workflow dispatch, upload or release.

Pushing to `main` can publish a release without a separate manual tagging step:

- **Auto release tag** reads `[package].version` from the root `Cargo.toml`. If `v0.8.0` is missing, it creates an annotated crate tag at the pushed commit. The schema stamp is not the crate tag.
- A tag pushed with the default workflow token needs an explicit **Release** dispatch. A personal access token push triggers the tag listener instead. If the tag exists but its release is missing, automation can dispatch the release for that existing tag.
- **Master Contract CI** validates the workspace and uploads `rpf-contract-master`. Tag runs can attach the contract documents and schema source to a GitHub Release.

## CI crash notes (keep this current)

These are the failure modes that have burned time on `main`. Fix the gate here before the next crate bump.

| Gate | Typical crash | What to do first |
| --- | --- | --- |
| **Public Safety** | `*.rpf` is blocked | Never commit interchange binaries. Tests may emit gitignored `.rpf` under `tests/data/fixtures/` from the XML/JSON snippets. |
| **Public Safety** | `*.xml` / `*.rdf` outside `tests/data/fixtures/` | Put CIM exchange snippets only in fixtures. |
| **Master Contract** | `cargo fmt --all -- --check` | Run `cargo fmt --all` before push. Clippy is **not** a Master Contract gate. |
| **Markdown Lint** | blanks-around-lists (`MD032`) | Blank line before/after lists in `CHANGELOG.md` and ADRs. |
| **Version Consistency** | root crate version ≠ `raptrix-cim-arrow` dep / crate | `./scripts/sync-versions.ps1 -Check` |
| **Auto release tag** | 403 or missing release | Check the workflow's Contents and Actions permissions and the tag's target before any approved retry. |
| **Release** | `scripts/pre-release-check.ps1` (fmt / check / test) on Linux | Same commands as Master Contract; matrix is Windows / Linux / macOS. |

Do **not** hard-code machine-local paths (OneDrive, usernames, `External_Share`) in tests. Optional local datasets belong behind `RAPTRIX_TEST_DATA_ROOT` or `RAPTRIX_EXTERNAL_RPF_DIR`.

## Future versioning

Normally a schema patch keeps the wire shape unchanged. Use a minor version for
additive wire changes and a major version for breaking changes after 0.x. The
v0.14.7 exception is not a precedent for future patches. Document each change's
read range, writer stamp, migration path and downstream validation requirements.
