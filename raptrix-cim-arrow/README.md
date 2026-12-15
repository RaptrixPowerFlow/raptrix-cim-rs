# raptrix-cim-arrow

Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power

Part of the Raptrix Powerflow ecosystem.

This crate supports the shared open converter suite published at [RaptrixPowerFlow](https://github.com/RaptrixPowerFlow/).

Copyright (c) 2026 Raptrix Power

`raptrix-cim-arrow` is the shared crate for the locked Raptrix Power Interchange (`.rpf`) contract.

**Crate 0.8.0 targets RPF v0.14.7.** This is a breaking pre-freeze exception.
Read only `v0.14.7` or `0.14.7`; always write `v0.14.7`. Re-emit older cases from
authoritative inputs. Neither restamping nor patching an older file is a migration.

It owns:

- canonical Arrow schema definitions
- metadata and branding constants
- deterministic table ordering and lookup helpers
- generic Arrow IPC `.rpf` root-file assembly
- patch-based re-export (`apply_rpf_patch` / FFI `apply_rpf_patch_c`) so solvers can overlay `*_solved` tables without dropping converter-owned enrichment (GIS, contingencies, RAS, diagrams, …)
- generic `.rpf` readback, summary, and metadata inspection helpers

It does not parse CIM, PSS/E, or any other source format. Converters map source data to canonical Arrow `RecordBatch` values before calling `write_root_rpf`.

## Writer checklist

- Supply all 19 required tables in `all_table_schemas()`, including `dc_converters` even when empty. Use `RootWriteOptions` for optional groups. The writer derives logical row counts and optional feature flags from the output rows and uses ZSTD by default.
- Use signed `Dictionary(Int32, Utf8)` name dictionaries and stable nonblank `shunt_id` values for parents, banks and solved rows. Use `Timestamp(Microsecond, UTC)` for timestamps, including `model_verified_utc`.
- Keep per-unit end admittances on branches only. Do not add them to bus shunts or total line charging. Supply FACTS inputs in `facts_devices`.
- Use `facility_memberships`, `sal_provenance` and `model_upgrade_audit` for converter-owned enrichment. Put advisory fields in `scenario_context`. Keep solver-owned `contingency_outcomes` out of planning cases.
- When applying a fresh actual base solve, supply fresh contingency outcomes or let the patch remove stale outcomes. A metadata edit or seed alone does not count as a new solve.

See the [schema contract](../docs/schema-contract.md) for exact layouts and ownership, and the [migration guide](../MIGRATION.md) for the changes from earlier releases.

