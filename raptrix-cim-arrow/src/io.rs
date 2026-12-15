/*
Raptrix CIM-Arrow — High-performance open CIM profile by Raptrix Power
Copyright (c) 2026 Raptrix Power
*/

// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Generic Arrow IPC read/write helpers for Raptrix Power Interchange files.
//!
//! These APIs are intentionally source-format-agnostic. Callers are expected to
//! prepare canonical table batches before invoking the writer.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io::Cursor;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail, ensure};
use arrow::array::{Array, ArrayRef, BooleanBufferBuilder, StructArray, new_null_array};
use arrow::buffer::NullBuffer;
use arrow::compute::{concat, concat_batches};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::ipc::CompressionType;
use arrow::ipc::reader::FileReader;
use arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use memmap2::MmapOptions;

use crate::schema::*;
use crate::validation::validate_relations;

/// Resolves Arrow IPC body compression from `RAPTRIX_RPF_IPC_CODEC`.
///
/// Defaults to `ZSTD` (fast level, ~18× smaller RPF files with faster parse).
/// Accepted values (case-insensitive): `zstd`, `lz4` / `lz4_frame`, `none` / `off` / `0`.
pub fn ipc_write_options_from_env() -> Result<IpcWriteOptions> {
    let raw = std::env::var("RAPTRIX_RPF_IPC_CODEC").unwrap_or_default();
    let trimmed = raw.trim().to_ascii_lowercase();
    let codec = match trimmed.as_str() {
        "" | "zstd" => Some(CompressionType::ZSTD),
        "lz4" | "lz4_frame" => Some(CompressionType::LZ4_FRAME),
        "none" | "off" | "0" | "uncompressed" => None,
        other => bail!("unsupported RAPTRIX_RPF_IPC_CODEC '{other}'; expected zstd, lz4, or none"),
    };
    IpcWriteOptions::default()
        .try_with_compression(codec)
        .context("failed to configure Arrow IPC compression options")
}

/// Summary stats for a single logical table found in an `.rpf` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSummary {
    /// Root table name.
    pub table_name: String,
    /// Number of root record batches that contributed rows to this table.
    pub batches: usize,
    /// Total logical row count across contributing batches.
    pub rows: usize,
}

/// Aggregate summary stats for an `.rpf` file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RpfSummary {
    /// Per-table row and batch counts.
    pub tables: Vec<TableSummary>,
    /// Total count of logical table batches encountered.
    pub total_batches: usize,
    /// Total logical row count across all tables.
    pub total_rows: usize,
    /// Number of canonical required tables for this schema version.
    pub canonical_table_count: usize,
    /// Whether every canonical required table was present.
    pub has_all_canonical_tables: bool,
}

impl RpfSummary {
    /// Returns the logical row count for a named table if it was present.
    pub fn table_rows(&self, table_name: &str) -> Option<usize> {
        self.tables
            .iter()
            .find(|table| table.table_name == table_name)
            .map(|table| table.rows)
    }
}

/// Selects optional tables after the 19 required root columns. The writer omits
/// empty optional groups but retains individual placeholders in populated groups.
#[derive(Debug, Clone, Copy, Default)]
pub struct RootWriteOptions {
    /// Include node-breaker detail, switch detail and connectivity nodes.
    pub include_node_breaker_detail: bool,
    /// Include diagram objects and points.
    pub include_diagram_layout: bool,
    /// Mark contingencies payload as stub-derived.
    pub contingencies_are_stub: bool,
    /// Mark dynamics payload as stub-derived.
    pub dynamics_are_stub: bool,
    /// Include solved buses, generators and switched shunts. A seed-only
    /// warm start may have zero rows in the latter two tables.
    pub include_solved_state: bool,
    /// Include authoritative FACTS device inputs.
    pub include_facts_devices: bool,
    /// Include FACTS replay results. Requires `include_facts_devices`.
    pub include_facts_solved: bool,
    /// Include computational load profiles.
    pub include_computational_load_profiles: bool,
    /// Include protection contingencies.
    pub include_protection_contingencies: bool,
    /// Include topology deltas. Requires `include_protection_contingencies`.
    pub include_topology_changes: bool,
    /// Include remedial action schemes.
    pub include_remedial_action_schemes: bool,
    /// Include contingency island analysis.
    pub include_contingency_island_analysis: bool,
    /// Include contingency sequences.
    pub include_contingency_sequences: bool,
    /// Include facility membership flags and tags.
    pub include_facility_memberships: bool,
    /// Include solver outcomes keyed by contingency.
    pub include_contingency_outcomes: bool,
    /// Include SAL lineage.
    pub include_sal_provenance: bool,
    /// Include the model upgrade audit.
    pub include_model_upgrade_audit: bool,
    /// Include scenario and advisory context.
    pub include_scenario_context: bool,
    /// Include solved reactive-limit targets.
    pub include_q_limits_solved: bool,
    /// Include per-bus feasibility certificate rows.
    pub include_feasibility_certificate_buses: bool,
    /// Include connectivity groups.
    pub include_connectivity_groups: bool,
}

/// Returns the metadata key used to store the logical row count for a table.
pub fn row_count_metadata_key(table_name: &str) -> String {
    format!("rpf.rows.{table_name}")
}

// Layout, selection and feature derivation share a single ordering. Solved
// state uses rpf.solved_state_presence instead of a boolean feature flag.
pub(crate) struct OptionalGroup {
    enabled: bool,
    pub(crate) feature: Option<&'static str>,
    pub(crate) tables: &'static [&'static str],
}

pub(crate) fn optional_groups(o: &RootWriteOptions) -> [OptionalGroup; 19] {
    let group = |enabled, feature, tables| OptionalGroup {
        enabled,
        feature,
        tables,
    };
    [
        group(
            o.include_node_breaker_detail,
            Some(METADATA_KEY_FEATURE_NODE_BREAKER),
            &[
                TABLE_NODE_BREAKER_DETAIL,
                TABLE_SWITCH_DETAIL,
                TABLE_CONNECTIVITY_NODES,
            ],
        ),
        group(
            o.include_diagram_layout,
            Some(METADATA_KEY_FEATURE_DIAGRAM_LAYOUT),
            &[TABLE_DIAGRAM_OBJECTS, TABLE_DIAGRAM_POINTS],
        ),
        group(
            o.include_solved_state,
            None,
            &[
                TABLE_BUSES_SOLVED,
                TABLE_GENERATORS_SOLVED,
                TABLE_SWITCHED_SHUNTS_SOLVED,
            ],
        ),
        group(
            o.include_facts_devices,
            Some(METADATA_KEY_FEATURE_FACTS),
            &[TABLE_FACTS_DEVICES],
        ),
        group(
            o.include_facts_solved,
            Some(METADATA_KEY_FEATURE_FACTS_SOLVED),
            &[TABLE_FACTS_SOLVED],
        ),
        group(
            o.include_protection_contingencies,
            Some(METADATA_KEY_FEATURE_PROTECTION_CONTINGENCIES),
            &[TABLE_PROTECTION_CONTINGENCIES],
        ),
        group(
            o.include_topology_changes,
            Some(METADATA_KEY_FEATURE_TOPOLOGY_CHANGES),
            &[TABLE_TOPOLOGY_CHANGES],
        ),
        group(
            o.include_remedial_action_schemes,
            Some(METADATA_KEY_FEATURE_REMEDIAL_ACTION_SCHEMES),
            &[TABLE_REMEDIAL_ACTION_SCHEMES],
        ),
        group(
            o.include_contingency_island_analysis,
            Some(METADATA_KEY_FEATURE_CONTINGENCY_ISLAND_ANALYSIS),
            &[TABLE_CONTINGENCY_ISLAND_ANALYSIS],
        ),
        group(
            o.include_computational_load_profiles,
            Some(METADATA_KEY_FEATURE_COMPUTATIONAL_LOAD_PROFILES),
            &[TABLE_COMPUTATIONAL_LOAD_PROFILES],
        ),
        group(
            o.include_contingency_sequences,
            Some(METADATA_KEY_FEATURE_CONTINGENCY_SEQUENCES),
            &[TABLE_CONTINGENCY_SEQUENCES],
        ),
        group(
            o.include_facility_memberships,
            Some(METADATA_KEY_FEATURE_FACILITY_MEMBERSHIPS),
            &[TABLE_FACILITY_MEMBERSHIPS],
        ),
        group(
            o.include_contingency_outcomes,
            Some(METADATA_KEY_FEATURE_CONTINGENCY_OUTCOMES),
            &[TABLE_CONTINGENCY_OUTCOMES],
        ),
        group(
            o.include_sal_provenance,
            Some(METADATA_KEY_FEATURE_SAL_PROVENANCE),
            &[TABLE_SAL_PROVENANCE],
        ),
        group(
            o.include_model_upgrade_audit,
            Some(METADATA_KEY_FEATURE_MODEL_UPGRADE_AUDIT),
            &[TABLE_MODEL_UPGRADE_AUDIT],
        ),
        group(
            o.include_scenario_context,
            Some(METADATA_KEY_FEATURE_SCENARIO_CONTEXT),
            &[TABLE_SCENARIO_CONTEXT],
        ),
        group(
            o.include_q_limits_solved,
            Some(METADATA_KEY_FEATURE_Q_LIMITS_SOLVED),
            &[TABLE_Q_LIMITS_SOLVED],
        ),
        group(
            o.include_feasibility_certificate_buses,
            Some(METADATA_KEY_FEATURE_FEASIBILITY_CERTIFICATE),
            &[TABLE_FEASIBILITY_CERTIFICATE_BUSES],
        ),
        group(
            o.include_connectivity_groups,
            Some(METADATA_KEY_FEATURE_CONNECTIVITY_GROUPS),
            &[TABLE_CONNECTIVITY_GROUPS],
        ),
    ]
}

pub(crate) fn validate_supported_rpf_version(metadata: &HashMap<String, String>) -> Result<()> {
    let version = metadata
        .get(METADATA_KEY_RPF_VERSION)
        .or_else(|| metadata.get(METADATA_KEY_VERSION))
        .context("invalid RPF file metadata: missing version tag")?;
    ensure!(
        SUPPORTED_RPF_VERSIONS.contains(&version.as_str()),
        "unsupported RPF version '{version}'; supported versions are {}",
        SUPPORTED_RPF_VERSIONS.join(", ")
    );
    if let Some(alias) = metadata.get(METADATA_KEY_VERSION) {
        ensure!(
            alias == version,
            "invalid RPF file metadata: '{METADATA_KEY_VERSION}'='{alias}' does not match '{METADATA_KEY_RPF_VERSION}'='{version}'"
        );
    }
    Ok(())
}

fn table_field(name: &str, schema: &Schema) -> Field {
    Field::new(name, DataType::Struct(schema.fields().clone()), true)
}

/// Builds the canonical root schema for an RPF Arrow IPC file.
pub fn root_rpf_schema(include_node_breaker_detail: bool, include_diagram_layout: bool) -> Schema {
    root_rpf_schema_with_options(&RootWriteOptions {
        include_node_breaker_detail,
        include_diagram_layout,
        ..Default::default()
    })
}

/// Builds the requested layout before the writer suppresses empty optional groups.
pub fn root_rpf_schema_with_options(options: &RootWriteOptions) -> Schema {
    let mut fields: Vec<_> = all_table_schemas()
        .into_iter()
        .map(|(name, schema)| table_field(name, &schema))
        .collect();
    for group in optional_groups(options) {
        if group.enabled {
            for &name in group.tables {
                fields.push(table_field(
                    name,
                    &table_schema(name).expect("registered optional table"),
                ));
            }
        }
    }
    Schema::new_with_metadata(fields, schema_metadata())
}

fn check_fields(name: &str, actual: &Fields, expected: &Fields) -> Result<()> {
    ensure!(
        actual.len() == expected.len(),
        "schema drift in table '{name}': expected {} fields, found {}",
        expected.len(),
        actual.len()
    );
    for (index, (got, want)) in actual.iter().zip(expected).enumerate() {
        ensure!(
            got == want,
            "schema drift in table '{name}' at index {index}: expected {want:?}, found {got:?}"
        );
    }
    Ok(())
}

fn open_rpf(path: &Path) -> Result<FileReader<Cursor<memmap2::Mmap>>> {
    let file = File::open(path)
        .with_context(|| format!("failed to open .rpf file at {}", path.display()))?;
    let mmap = unsafe { MmapOptions::new().map(&file) }
        .with_context(|| format!("failed to memory-map .rpf file at {}", path.display()))?;
    let reader = FileReader::try_new(Cursor::new(mmap), None).with_context(|| {
        format!(
            "failed to open Arrow IPC file reader for {}",
            path.display()
        )
    })?;
    let schema = reader.schema();
    validate_supported_rpf_version(schema.metadata())?;
    let stamp = schema
        .metadata()
        .get(METADATA_KEY_RPF_VERSION)
        .or_else(|| schema.metadata().get(METADATA_KEY_VERSION));
    for key in [METADATA_KEY_RPF_VERSION, METADATA_KEY_VERSION] {
        if let Some(value) = reader.custom_metadata().get(key) {
            ensure!(
                stamp == Some(value),
                "conflicting RPF schema and footer values for '{key}'"
            );
        }
    }
    Ok(reader)
}

/// Reads file-level root metadata without decoding the record batch payload.
pub fn rpf_file_metadata(path: impl AsRef<Path>) -> Result<HashMap<String, String>> {
    Ok(open_rpf(path.as_ref())?.schema().metadata().clone())
}

// Readers match root columns by name. Within each known table every field,
// including nested nullability and dictionary index types, must match exactly.
fn logical_schemas(root: &Schema) -> Result<Vec<Arc<Schema>>> {
    let mut names = HashSet::new();
    let mut required: HashMap<_, _> = all_table_schemas().into_iter().collect();
    let mut schemas = Vec::with_capacity(root.fields().len());
    for field in root.fields() {
        let name = field.name().as_str();
        ensure!(names.insert(name), "duplicate RPF root table '{name}'");
        ensure!(name != "dynamics", "invalid RPF root table alias '{name}'");
        let DataType::Struct(fields) = field.data_type() else {
            bail!("invalid root column '{name}': expected Struct");
        };
        let schema = if let Some(expected) = required.remove(name).or_else(|| table_schema(name)) {
            ensure!(field.is_nullable(), "root table '{name}' must be nullable");
            check_fields(name, fields, expected.fields())?;
            expected
        } else {
            // Preserve extension fields and their metadata as an opaque Arrow batch.
            Schema::new_with_metadata(fields.clone(), field.metadata().clone())
        };
        schemas.push(Arc::new(schema));
    }
    if let Some(name) = required.keys().next() {
        bail!("invalid RPF root schema: missing required table '{name}'");
    }
    for key in root.metadata().keys() {
        if let Some(name) = key.strip_prefix("rpf.rows.") {
            ensure!(names.contains(name), "row count for absent table '{name}'");
        }
    }
    Ok(schemas)
}

fn logical_batch(name: &str, schema: Arc<Schema>, column: &ArrayRef) -> Result<RecordBatch> {
    let array = column
        .as_any()
        .downcast_ref::<StructArray>()
        .with_context(|| format!("invalid root column '{name}': expected StructArray"))?;
    let rows = array.len() - array.null_count();
    // A null in the logical prefix cannot be repaired by dropping a valid tail row.
    if let Some(validity) = array.nulls() {
        ensure!(
            validity.slice(0, rows).null_count() == 0,
            "invalid padding for table '{name}': null struct inside logical rows"
        );
    }
    let columns = array.columns().iter().map(|c| c.slice(0, rows)).collect();
    RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .with_context(|| format!("failed reconstructing logical table '{name}'"))
}

fn read_root(
    path: &Path,
    written: Option<&RootWriteOptions>,
) -> Result<Vec<(String, RecordBatch)>> {
    let mut reader = open_rpf(path)?;
    let root = reader.schema();
    let schemas = logical_schemas(&root)?;
    let metadata = root.metadata();
    let batch_count = reader.num_batches();
    ensure!(
        batch_count > 0,
        "RPF file did not contain any root record batches"
    );
    let mut tables = Vec::new();
    for batch in &mut reader {
        let batch = batch
            .with_context(|| format!("failed reading root record batch from {}", path.display()))?;
        for (index, schema) in schemas.iter().enumerate() {
            let name = root.field(index).name();
            let table = logical_batch(name, schema.clone(), batch.column(index))?;
            tables.push((name.clone(), table));
        }
    }

    // Validate across batch boundaries without concatenating the ordinary
    // single-batch case. Preserve the original batches for summary callers.
    let mut combined = Vec::new();
    if batch_count > 1 {
        for (index, schema) in schemas.iter().enumerate() {
            let chunks = tables
                .iter()
                .skip(index)
                .step_by(schemas.len())
                .map(|(_, batch)| batch);
            combined.push((
                root.field(index).name().clone(),
                concat_batches(schema, chunks)?,
            ));
        }
    }
    let logical = if batch_count == 1 { &tables } else { &combined };
    let by_name: HashMap<_, _> = logical.iter().map(|(n, b)| (n.as_str(), b)).collect();
    for (&name, table) in &by_name {
        let key = row_count_metadata_key(name);
        let value = metadata
            .get(&key)
            .with_context(|| format!("missing row count metadata '{key}'"))?;
        let rows = value
            .parse::<usize>()
            .with_context(|| format!("invalid row count metadata '{key}'='{value}'"))?;
        ensure!(
            rows == table.num_rows(),
            "invalid row count metadata '{key}': declared {rows}, found {} logical rows",
            table.num_rows()
        );
    }
    if let Some(options) = written {
        ensure!(
            batch_count == 1,
            "post-write contract violation: expected one root batch"
        );
        validate_written_schema(&root, options, &by_name)?;
    }
    validate_relations(&by_name, metadata)?;
    Ok(tables)
}

/// Reads logical tables including unknown extensions. Root padding is never returned.
pub fn read_rpf_tables(path: impl AsRef<Path>) -> Result<Vec<(String, RecordBatch)>> {
    read_root(path.as_ref(), None)
}

/// Reads an `.rpf` file and returns table-level row and batch counts.
pub fn summarize_rpf(path: impl AsRef<Path>) -> Result<RpfSummary> {
    let tables = read_rpf_tables(path)?;
    let total_batches = tables.len();
    let total_rows = tables.iter().map(|(_, batch)| batch.num_rows()).sum();
    let mut summaries: Vec<TableSummary> = Vec::new();
    let mut indices = HashMap::new();
    for (name, batch) in tables {
        let index = *indices.entry(name.clone()).or_insert_with(|| {
            summaries.push(TableSummary {
                table_name: name,
                batches: 0,
                rows: 0,
            });
            summaries.len() - 1
        });
        summaries[index].batches += 1;
        summaries[index].rows += batch.num_rows();
    }
    Ok(RpfSummary {
        tables: summaries,
        total_batches,
        total_rows,
        canonical_table_count: all_table_schemas().len(),
        has_all_canonical_tables: true, // read_root rejects missing required columns.
    })
}

fn check_options(options: &RootWriteOptions) -> Result<()> {
    ensure!(
        !options.include_facts_solved || options.include_facts_devices,
        "invalid RootWriteOptions: include_facts_solved=true requires include_facts_devices=true"
    );
    ensure!(
        !options.include_topology_changes || options.include_protection_contingencies,
        "invalid RootWriteOptions: include_topology_changes=true requires include_protection_contingencies=true"
    );
    Ok(())
}

fn set_flag(metadata: &mut HashMap<String, String>, key: &str, enabled: bool) {
    if enabled {
        metadata.insert(key.to_string(), "true".to_string());
    } else {
        metadata.remove(key);
    }
}

fn write_schema(
    tables: &HashMap<&str, RecordBatch>,
    options: &RootWriteOptions,
    additional: &HashMap<String, String>,
) -> Result<Schema> {
    check_options(options)?;
    if additional.contains_key(METADATA_KEY_VERSION)
        || additional.contains_key(METADATA_KEY_RPF_VERSION)
    {
        validate_supported_rpf_version(additional)?;
    }
    let requested = root_rpf_schema_with_options(options);
    let mut metadata = requested.metadata().clone();
    for (key, value) in additional {
        if !key.starts_with("rpf.rows.")
            && !matches!(
                key.as_str(),
                METADATA_KEY_VERSION
                    | METADATA_KEY_RPF_VERSION
                    | METADATA_KEY_BRANDING
                    | "raptrix.features.dc_converters"
            )
        {
            metadata.insert(key.clone(), value.clone());
        }
    }
    set_flag(
        &mut metadata,
        METADATA_KEY_FEATURE_CONTINGENCIES_STUB,
        options.contingencies_are_stub,
    );
    set_flag(
        &mut metadata,
        METADATA_KEY_FEATURE_DYNAMICS_STUB,
        options.dynamics_are_stub,
    );

    let mut omitted = HashSet::new();
    for group in optional_groups(options) {
        let populated = group.enabled
            && group
                .tables
                .iter()
                .any(|&name| tables.get(name).is_some_and(|t| t.num_rows() > 0));
        if let Some(key) = group.feature {
            set_flag(&mut metadata, key, populated);
        }
        if !populated {
            omitted.extend(group.tables.iter().copied());
        }
    }
    metadata.remove(METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE);
    if metadata.contains_key(METADATA_KEY_FEATURE_FACTS) {
        let presence = if metadata.contains_key(METADATA_KEY_FEATURE_FACTS_SOLVED) {
            "actual_solved"
        } else {
            "not_available"
        };
        metadata.insert(
            METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE.into(),
            presence.into(),
        );
    }
    for (flag, key, default) in [
        (
            METADATA_KEY_FEATURE_PROTECTION_CONTINGENCIES,
            METADATA_KEY_PROTECTION_FIDELITY,
            "logical",
        ),
        (
            METADATA_KEY_FEATURE_REMEDIAL_ACTION_SCHEMES,
            METADATA_KEY_RAS_SCHEMA_MODE,
            "canonical_v12",
        ),
    ] {
        if metadata.contains_key(flag) {
            metadata.entry(key.into()).or_insert_with(|| default.into());
        } else {
            metadata.remove(key);
        }
    }

    let mut fields = Vec::new();
    for field in requested.fields() {
        let name = field.name().as_str();
        let Some(table) = tables.get(name) else {
            if omitted.contains(name) {
                continue;
            }
            bail!("missing required table batch '{name}'");
        };
        let DataType::Struct(expected) = field.data_type() else {
            unreachable!()
        };
        // Even an empty batch cannot silently replace a retired wire layout.
        check_fields(name, table.schema_ref().fields(), expected)?;
        if !omitted.contains(name) {
            fields.push(field.clone());
        }
    }
    // Disabled known tables are not extensions, even if supplied in the input map.
    let mut extensions = Vec::new();
    for (&name, table) in tables {
        ensure!(name != "dynamics", "invalid RPF root table alias '{name}'");
        if !omitted.contains(name) && requested.index_of(name).is_err() {
            extensions.push((name, table));
        }
    }
    extensions.sort_unstable_by_key(|(name, _)| *name);
    for (name, table) in extensions {
        fields.push(Arc::new(
            table_field(name, table.schema_ref())
                .with_metadata(table.schema_ref().metadata().clone()),
        ));
    }
    for field in &fields {
        let name = field.name().as_str();
        metadata.insert(
            row_count_metadata_key(name),
            tables[name].num_rows().to_string(),
        );
    }
    Ok(Schema::new_with_metadata(fields, metadata))
}

fn padded_table(name: &str, table: &RecordBatch, max_rows: usize) -> Result<ArrayRef> {
    let rows = table.num_rows();
    let padding = max_rows - rows;
    let fields = table.schema_ref().fields().clone();
    if padding == 0 {
        return Ok(Arc::new(StructArray::from(table.clone())));
    }
    if rows == 0 {
        return Ok(new_null_array(&DataType::Struct(fields), max_rows));
    }
    let mut columns = Vec::with_capacity(table.num_columns());
    for column in table.columns() {
        let tail = new_null_array(column.data_type(), padding);
        columns.push(
            concat(&[column.as_ref(), tail.as_ref()])
                .with_context(|| format!("failed to pad table '{name}' to root row length"))?,
        );
    }
    let mut validity = BooleanBufferBuilder::new(max_rows);
    validity.append_n(rows, true);
    validity.append_n(padding, false);
    Ok(Arc::new(StructArray::try_new_with_length(
        fields,
        columns,
        Some(NullBuffer::new(validity.finish())),
        max_rows,
    )?))
}

/// Writes a canonical root `.rpf` Arrow IPC file from prepared table batches.
pub fn write_root_rpf(
    output_path: impl AsRef<Path>,
    table_batches: &HashMap<&str, RecordBatch>,
    options: &RootWriteOptions,
) -> Result<()> {
    write_root_rpf_with_metadata(output_path, table_batches, options, &HashMap::new())
}

/// Writes a canonical root file, deriving counts, version and table features
/// from the final logical payload, never from inherited metadata.
pub fn write_root_rpf_with_metadata(
    output_path: impl AsRef<Path>,
    table_batches: &HashMap<&str, RecordBatch>,
    options: &RootWriteOptions,
    additional_root_metadata: &HashMap<String, String>,
) -> Result<()> {
    let output_path = output_path.as_ref();
    let schema = Arc::new(write_schema(
        table_batches,
        options,
        additional_root_metadata,
    )?);
    let max_rows = schema
        .fields()
        .iter()
        .map(|field| table_batches[field.name().as_str()].num_rows())
        .max()
        .unwrap_or(0);
    let write_options = ipc_write_options_from_env()?;
    {
        let mut columns = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let name = field.name().as_str();
            columns.push(padded_table(name, &table_batches[name], max_rows)?);
        }
        let batch = RecordBatch::try_new(schema.clone(), columns)
            .context("failed to build root RPF record batch")?;
        let output = File::create(output_path).with_context(|| {
            format!(
                "failed to create output .rpf file at {}",
                output_path.display()
            )
        })?;
        let mut writer = FileWriter::try_new_with_options(output, &schema, write_options)
            .context("failed to initialize root Arrow IPC FileWriter")?;
        writer.write_metadata(METADATA_KEY_BRANDING, BRANDING);
        writer.write_metadata(METADATA_KEY_VERSION, RPF_VERSION);
        writer.write_metadata(METADATA_KEY_RPF_VERSION, RPF_VERSION);
        writer
            .write(&batch)
            .context("failed writing root RPF record batch")?;
        writer
            .finish()
            .context("failed finishing root Arrow IPC file")?;
    }
    validate_rpf_file(output_path, options)
}

fn validate_written_schema(
    root: &Schema,
    options: &RootWriteOptions,
    tables: &HashMap<&str, &RecordBatch>,
) -> Result<()> {
    check_options(options)?;
    let metadata = root.metadata();
    for (key, value) in [
        (METADATA_KEY_VERSION, RPF_VERSION),
        (METADATA_KEY_RPF_VERSION, RPF_VERSION),
        (METADATA_KEY_BRANDING, BRANDING),
    ] {
        ensure!(
            metadata.get(key).map(String::as_str) == Some(value),
            "post-write contract violation: '{key}' must be '{value}'"
        );
    }
    ensure!(
        !metadata.contains_key("raptrix.features.dc_converters"),
        "post-write contract violation: dc_converters is required and has no feature flag"
    );
    let mut expected: Vec<_> = all_table_schemas()
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    for group in optional_groups(options) {
        let populated = group
            .tables
            .iter()
            .any(|&name| tables.get(name).is_some_and(|t| t.num_rows() > 0));
        if group.enabled && populated {
            expected.extend_from_slice(group.tables);
            if let Some(key) = group.feature {
                ensure!(
                    metadata.get(key).map(String::as_str) == Some("true"),
                    "post-write contract violation: '{key}' must be true"
                );
            }
        }
    }
    for (index, name) in expected.iter().enumerate() {
        ensure!(
            root.fields()
                .get(index)
                .is_some_and(|field| field.name() == name),
            "post-write contract violation: root column {index} expected '{name}'"
        );
    }
    for field in root.fields().iter().skip(expected.len()) {
        ensure!(
            table_schema(field.name()).is_none(),
            "post-write contract violation: unexpected root table '{}'",
            field.name()
        );
    }
    Ok(())
}

/// Validates a just-written file including canonical order, stamps and logical rows.
pub fn validate_rpf_file(path: impl AsRef<Path>, options: &RootWriteOptions) -> Result<()> {
    read_root(path.as_ref(), Some(options))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{
        BooleanArray, Float32Array, Float64Array, Int32Array, ListArray, StringArray,
        StringDictionaryBuilder, TimestampMicrosecondArray, new_empty_array,
    };
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::Int32Type;
    use std::path::PathBuf;

    fn path(test: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "raptrix_arrow_io_{}_{test}.rpf",
            std::process::id()
        ))
    }

    fn empty_tables() -> HashMap<&'static str, RecordBatch> {
        all_table_schemas()
            .into_iter()
            .map(|(name, schema)| (name, RecordBatch::new_empty(Arc::new(schema))))
            .collect()
    }

    fn empty_root() -> Result<Schema> {
        write_schema(
            &empty_tables(),
            &RootWriteOptions::default(),
            &HashMap::new(),
        )
    }

    // Deliberately bypass the canonical writer so negative cases test the reader.
    fn write_empty(path: &Path, schema: Schema) -> Result<()> {
        let batch = RecordBatch::new_empty(Arc::new(schema));
        let mut writer = FileWriter::try_new(File::create(path)?, batch.schema_ref())?;
        writer.write(&batch)?;
        writer.finish()?;
        Ok(())
    }

    fn one_dict(value: &str) -> ArrayRef {
        let mut builder = StringDictionaryBuilder::<Int32Type>::new();
        builder.append(value).unwrap();
        Arc::new(builder.finish())
    }

    // Synthetic one-row payload with explicit values for required scalar fields.
    fn row(schema: Schema, values: &[(&str, ArrayRef)]) -> Result<RecordBatch> {
        let mut columns = Vec::new();
        for field in schema.fields() {
            if let Some((_, value)) = values.iter().find(|(name, _)| *name == field.name()) {
                columns.push(value.clone());
            } else if field.is_nullable() {
                columns.push(new_null_array(field.data_type(), 1));
            } else if let DataType::List(item) = field.data_type() {
                columns.push(Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::from_lengths([0]),
                    new_empty_array(item.data_type()),
                    None,
                )));
            } else {
                bail!("missing synthetic field '{}'", field.name());
            }
        }
        Ok(RecordBatch::try_new(Arc::new(schema), columns)?)
    }

    fn all_options() -> RootWriteOptions {
        RootWriteOptions {
            include_node_breaker_detail: true,
            include_diagram_layout: true,
            contingencies_are_stub: true,
            dynamics_are_stub: true,
            include_solved_state: true,
            include_facts_devices: true,
            include_facts_solved: true,
            include_computational_load_profiles: true,
            include_protection_contingencies: true,
            include_topology_changes: true,
            include_remedial_action_schemes: true,
            include_contingency_island_analysis: true,
            include_contingency_sequences: true,
            include_facility_memberships: true,
            include_contingency_outcomes: true,
            include_sal_provenance: true,
            include_model_upgrade_audit: true,
            include_scenario_context: true,
            include_q_limits_solved: true,
            include_feasibility_certificate_buses: true,
            include_connectivity_groups: true,
        }
    }

    #[test]
    fn canonical_order_and_required_empty_dc() -> Result<()> {
        let path = path("dc");
        let mut tables = empty_tables();
        let options = RootWriteOptions::default();
        let full = root_rpf_schema_with_options(&all_options());
        let names: Vec<_> = full.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(
            &names[18..],
            &[
                "dc_converters",
                "node_breaker_detail",
                "switch_detail",
                "connectivity_nodes",
                "diagram_objects",
                "diagram_points",
                "buses_solved",
                "generators_solved",
                "switched_shunts_solved",
                "facts_devices",
                "facts_solved",
                "protection_contingencies",
                "topology_changes",
                "remedial_action_schemes",
                "contingency_island_analysis",
                "computational_load_profiles",
                "contingency_sequences",
                "facility_memberships",
                "contingency_outcomes",
                "sal_provenance",
                "model_upgrade_audit",
                "scenario_context",
                "q_limits_solved",
                "feasibility_certificate_buses",
                "connectivity_groups",
            ]
        );
        write_root_rpf(&path, &tables, &options)?;
        let summary = summarize_rpf(&path)?;
        assert_eq!(summary.canonical_table_count, 19);
        assert_eq!(summary.tables.len(), 19);
        assert_eq!(summary.table_rows(TABLE_DC_CONVERTERS), Some(0));
        assert!(!rpf_file_metadata(&path)?.contains_key("raptrix.features.dc_converters"));
        tables.remove(TABLE_DC_CONVERTERS);
        let err = write_root_rpf(&path, &tables, &options).unwrap_err();
        assert!(err.to_string().contains(TABLE_DC_CONVERTERS));
        let schema = empty_root()?;
        write_empty(&path, schema.project(&(0..18).collect::<Vec<_>>())?)?;
        assert!(
            read_rpf_tables(&path)
                .unwrap_err()
                .to_string()
                .contains(TABLE_DC_CONVERTERS)
        );
        Ok(())
    }

    #[test]
    fn version_gate_checks_aliases_and_canonicalizes_output() -> Result<()> {
        let path = path("versions");
        for version in [
            "0.14.7", "v0.14.7", "v0.14.6", "0.14.5", "v0.15.0", " v0.14.7", "",
        ] {
            let mut root = empty_root()?;
            for key in [METADATA_KEY_VERSION, METADATA_KEY_RPF_VERSION] {
                root.metadata.insert(key.into(), version.into());
            }
            write_empty(&path, root.clone())?;
            let supported = matches!(version, "0.14.7" | "v0.14.7");
            assert_eq!(read_rpf_tables(&path).is_ok(), supported, "{version}");
            assert_eq!(rpf_file_metadata(&path).is_ok(), supported);
            let result = write_root_rpf_with_metadata(
                &path,
                &empty_tables(),
                &Default::default(),
                root.metadata(),
            );
            if supported {
                result?;
                let meta = rpf_file_metadata(&path)?;
                assert_eq!(meta[METADATA_KEY_VERSION], "v0.14.7");
                assert_eq!(meta[METADATA_KEY_RPF_VERSION], "v0.14.7");
            } else {
                assert!(result.is_err());
            }
        }
        let mut root = empty_root()?;
        root.metadata
            .insert(METADATA_KEY_VERSION.into(), "0.14.7".into());
        write_empty(&path, root.clone())?;
        assert!(read_rpf_tables(&path).is_err());
        root.metadata.remove(METADATA_KEY_VERSION);
        root.metadata.remove(METADATA_KEY_RPF_VERSION);
        write_empty(&path, root)?;
        assert!(read_rpf_tables(&path).is_err());
        Ok(())
    }

    #[test]
    fn restamped_prefixes_aliases_dialects_and_coercions_are_rejected() -> Result<()> {
        let path = path("drift");
        let mut cases = Vec::new();
        for name in [
            TABLE_BRANCHES,
            TABLE_GENERATORS,
            TABLE_LOADS,
            TABLE_TRANSFORMERS_2W,
            TABLE_TRANSFORMERS_3W,
            TABLE_SWITCHED_SHUNTS,
            TABLE_CONTINGENCIES,
            TABLE_MULTI_SECTION_LINES,
            TABLE_SWITCHED_SHUNT_BANKS,
            TABLE_DC_LINES_2W,
        ] {
            let mut fields = table_schema(name).unwrap().fields().to_vec();
            fields.pop();
            cases.push((name, fields));
        }
        let mut loads = loads_schema().fields().to_vec();
        loads[9] = Arc::new(Field::new(
            "name",
            DataType::Dictionary(Box::new(DataType::UInt32), Box::new(DataType::Utf8)),
            true,
        ));
        cases.push((TABLE_LOADS, loads));
        let mut dc = dc_lines_2w_schema().fields().to_vec();
        let index = dc_lines_2w_schema().index_of("converter_type")?;
        dc[index] = Arc::new(Field::new("is_vsc", DataType::Boolean, false));
        cases.push((TABLE_DC_LINES_2W, dc));
        let mut shunts = switched_shunt_banks_schema().fields().to_vec();
        let index = switched_shunt_banks_schema().index_of("shunt_id")?;
        shunts[index] = Arc::new(shunts[index].as_ref().clone().with_nullable(true));
        cases.push((TABLE_SWITCHED_SHUNT_BANKS, shunts));
        let mut branches = branches_schema().fields().to_vec();
        branches.push(Arc::new(Field::new("device_type", DataType::Utf8, true)));
        cases.push((TABLE_BRANCHES, branches));
        for (name, fields) in cases {
            let mut tables = empty_tables();
            let bad = Schema::new(fields);
            tables.insert(name, RecordBatch::new_empty(Arc::new(bad.clone())));
            let err = write_root_rpf(&path, &tables, &Default::default()).unwrap_err();
            assert!(err.to_string().contains(name), "{err:#}");
            let root = empty_root()?;
            let mut fields = root.fields().to_vec();
            fields[root.index_of(name)?] = Arc::new(table_field(name, &bad));
            write_empty(
                &path,
                Schema::new_with_metadata(fields, root.metadata().clone()),
            )?;
            let err = read_rpf_tables(&path).unwrap_err();
            assert!(err.to_string().contains(name), "{err:#}");
        }
        Ok(())
    }

    #[test]
    fn rejects_bad_counts_duplicates_and_interior_null_padding() -> Result<()> {
        let path = path("counts");
        for count in [None, Some("-1"), Some("invalid"), Some("1")] {
            let mut root = empty_root()?;
            let key = row_count_metadata_key(TABLE_BUSES);
            root.metadata.remove(&key);
            if let Some(count) = count {
                root.metadata.insert(key, count.into());
            }
            write_empty(&path, root)?;
            assert!(read_rpf_tables(&path).is_err());
        }
        let root = empty_root()?;
        let mut fields = root.fields().to_vec();
        fields.push(fields[0].clone());
        write_empty(
            &path,
            Schema::new_with_metadata(fields, root.metadata().clone()),
        )?;
        assert!(
            read_rpf_tables(&path)
                .unwrap_err()
                .to_string()
                .contains("duplicate")
        );
        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int32, true)]));
        let array: ArrayRef = Arc::new(StructArray::new(
            schema.fields().clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
            Some(NullBuffer::from(vec![true, false, true])),
        ));
        assert!(logical_batch("extension", schema, &array).is_err());
        Ok(())
    }

    #[test]
    fn reader_matches_by_name_writer_requires_order_and_preserves_extensions() -> Result<()> {
        let path = path("extension");
        let root = empty_root()?;
        let mut order: Vec<_> = (0..19).collect();
        order.swap(0, 18);
        write_empty(&path, root.project(&order)?)?;
        assert_eq!(read_rpf_tables(&path)?[0].0, TABLE_DC_CONVERTERS);
        assert!(validate_rpf_file(&path, &Default::default()).is_err());
        let mut tables = empty_tables();
        let schema = Schema::new_with_metadata(
            vec![Field::new("x", DataType::Int32, false)],
            HashMap::from([("vendor".into(), "synthetic".into())]),
        );
        let extension = RecordBatch::try_new(
            Arc::new(schema),
            vec![Arc::new(Int32Array::from(vec![7, 9]))],
        )?;
        tables.insert("future_extension", extension.clone());
        write_root_rpf(&path, &tables, &Default::default())?;
        let read = read_rpf_tables(&path)?;
        assert_eq!(read[19], ("future_extension".to_string(), extension));
        assert_eq!(read[18].1.num_rows(), 0);
        Ok(())
    }

    #[test]
    fn empty_groups_do_not_inherit_flags_counts_or_related_metadata() -> Result<()> {
        let path = path("empty_options");
        let options = all_options();
        let mut tables = empty_tables();
        let mut overrides = HashMap::from([
            ("raptrix.features.dc_converters".into(), "true".into()),
            (row_count_metadata_key(TABLE_DC_CONVERTERS), "87".into()),
            (METADATA_KEY_RAS_SCHEMA_MODE.into(), "stale".into()),
            (METADATA_KEY_PROTECTION_FIDELITY.into(), "stale".into()),
            (
                METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE.into(),
                "actual_solved".into(),
            ),
            ("vendor.note".into(), "preserved".into()),
        ]);
        for group in optional_groups(&options) {
            for &name in group.tables {
                tables.insert(
                    name,
                    RecordBatch::new_empty(Arc::new(table_schema(name).unwrap())),
                );
                overrides.insert(row_count_metadata_key(name), "123".into());
            }
            if let Some(key) = group.feature {
                overrides.insert(key.into(), "true".into());
            }
        }
        write_root_rpf_with_metadata(&path, &tables, &options, &overrides)?;
        assert_eq!(read_rpf_tables(&path)?.len(), 19);
        let meta = rpf_file_metadata(&path)?;
        assert_eq!(meta[&row_count_metadata_key(TABLE_DC_CONVERTERS)], "0");
        assert_eq!(meta[METADATA_KEY_FEATURE_CONTINGENCIES_STUB], "true");
        assert_eq!(meta[METADATA_KEY_FEATURE_DYNAMICS_STUB], "true");
        assert_eq!(meta["vendor.note"], "preserved");
        for key in overrides.keys() {
            if key != "vendor.note" && key != "rpf.rows.dc_converters" {
                assert!(!meta.contains_key(key), "leaked {key}");
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_true_flags_on_absent_and_empty_tables() -> Result<()> {
        let path = path("stale");
        for (name, key) in [
            (
                TABLE_REMEDIAL_ACTION_SCHEMES,
                METADATA_KEY_FEATURE_REMEDIAL_ACTION_SCHEMES,
            ),
            (TABLE_SAL_PROVENANCE, METADATA_KEY_FEATURE_SAL_PROVENANCE),
            (
                TABLE_CONTINGENCY_OUTCOMES,
                METADATA_KEY_FEATURE_CONTINGENCY_OUTCOMES,
            ),
        ] {
            let mut root = empty_root()?;
            root.metadata.insert(key.into(), "true".into());
            write_empty(&path, root.clone())?;
            assert!(read_rpf_tables(&path).is_err(), "absent {name}");
            let mut fields = root.fields().to_vec();
            fields.push(Arc::new(table_field(name, &table_schema(name).unwrap())));
            root.metadata
                .insert(row_count_metadata_key(name), "0".into());
            write_empty(
                &path,
                Schema::new_with_metadata(fields, root.metadata().clone()),
            )?;
            assert!(read_rpf_tables(&path).is_err(), "empty {name}");
        }
        Ok(())
    }

    #[test]
    fn computational_load_utc_and_zip_values_round_trip() -> Result<()> {
        use crate::{ComputationalLoadProfileRow, build_computational_load_profiles_batch};
        let path = path("clp");
        let mut tables = empty_tables();
        let timestamp = 1_793_491_200_123_456;
        let profiles = build_computational_load_profiles_batch(&[
            ComputationalLoadProfileRow {
                bus_id: Some(42),
                cooling_trip_v_pu: Some(0.35),
                model_verified_utc: Some(timestamp),
                ..Default::default()
            },
            ComputationalLoadProfileRow {
                bus_id: Some(43),
                ..Default::default()
            },
        ])?;
        tables.insert(TABLE_COMPUTATIONAL_LOAD_PROFILES, profiles);
        tables.insert(
            TABLE_LOADS,
            row(
                loads_schema(),
                &[
                    ("bus_id", Arc::new(Int32Array::from(vec![42]))),
                    ("id", one_dict("L1")),
                    ("name", one_dict("ZIP A")),
                    ("status", Arc::new(BooleanArray::from(vec![true]))),
                    ("p_pu", Arc::new(Float64Array::from(vec![1.2]))),
                    ("q_pu", Arc::new(Float64Array::from(vec![0.2]))),
                    ("p_i_pu", Arc::new(Float64Array::from(vec![0.5]))),
                    ("q_i_pu", Arc::new(Float64Array::from(vec![0.0]))),
                    ("p_y_pu", Arc::new(Float64Array::from(vec![0.03]))),
                ],
            )?,
        );
        let options = RootWriteOptions {
            include_computational_load_profiles: true,
            ..Default::default()
        };
        let mut inherited = empty_root()?.metadata().clone();
        inherited.insert(
            METADATA_KEY_FEATURE_COMPUTATIONAL_LOAD_PROFILES.into(),
            "false".into(),
        );
        write_root_rpf_with_metadata(&path, &tables, &options, &inherited)?;
        let read: HashMap<_, _> = read_rpf_tables(&path)?.into_iter().collect();
        let clp = &read[TABLE_COMPUTATIONAL_LOAD_PROFILES];
        let verified = clp
            .column_by_name("model_verified_utc")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(verified.value(0), timestamp);
        assert!(verified.is_null(1));
        assert_eq!(read[TABLE_LOADS], tables[TABLE_LOADS]);
        let meta = rpf_file_metadata(&path)?;
        assert_eq!(
            meta[METADATA_KEY_FEATURE_COMPUTATIONAL_LOAD_PROFILES],
            "true"
        );
        assert_eq!(meta["rpf.rows.loads"], "1");
        assert_eq!(meta["rpf.rows.computational_load_profiles"], "2");
        Ok(())
    }

    #[test]
    fn diagram_layout_and_sal_sidecars_round_trip_with_padding() -> Result<()> {
        let path = path("diagram");
        let mut tables = empty_tables();
        tables.insert(
            TABLE_DIAGRAM_OBJECTS,
            row(
                diagram_objects_schema(),
                &[
                    ("element_id", Arc::new(StringArray::from(vec!["bus:1"]))),
                    ("element_type", Arc::new(StringArray::from(vec!["bus"]))),
                    ("diagram_id", Arc::new(StringArray::from(vec!["overview"]))),
                    ("rotation", Arc::new(Float32Array::from(vec![15.0]))),
                    ("visible", Arc::new(BooleanArray::from(vec![true]))),
                ],
            )?,
        );
        tables.insert(
            TABLE_DIAGRAM_POINTS,
            RecordBatch::try_new(
                Arc::new(diagram_points_schema()),
                vec![
                    Arc::new(StringArray::from(vec!["bus:1", "bus:1"])),
                    Arc::new(StringArray::from(vec!["overview", "overview"])),
                    Arc::new(Int32Array::from(vec![0, 1])),
                    Arc::new(Float64Array::from(vec![10.0, 25.0])),
                    Arc::new(Float64Array::from(vec![30.0, 30.0])),
                ],
            )?,
        );
        tables.insert(
            TABLE_SAL_PROVENANCE,
            row(
                sal_provenance_schema(),
                &[
                    (
                        "baseline_source_case_id",
                        Arc::new(StringArray::from(vec!["synthetic"])),
                    ),
                    (
                        "sal_enhancement_timestamp",
                        Arc::new(
                            TimestampMicrosecondArray::from(vec![1234567]).with_timezone("UTC"),
                        ),
                    ),
                ],
            )?,
        );
        tables.insert(
            TABLE_MODEL_UPGRADE_AUDIT,
            row(
                model_upgrade_audit_schema(),
                &[
                    ("topology_change_id", Arc::new(Int32Array::from(vec![7]))),
                    ("change_type", one_dict("upgrade")),
                    ("change_source", one_dict("synthetic")),
                ],
            )?,
        );
        let options = RootWriteOptions {
            include_diagram_layout: true,
            include_sal_provenance: true,
            include_model_upgrade_audit: true,
            ..Default::default()
        };
        write_root_rpf(&path, &tables, &options)?;
        let meta = rpf_file_metadata(&path)?;
        for key in [
            METADATA_KEY_FEATURE_DIAGRAM_LAYOUT,
            METADATA_KEY_FEATURE_SAL_PROVENANCE,
            METADATA_KEY_FEATURE_MODEL_UPGRADE_AUDIT,
        ] {
            assert_eq!(meta[key], "true");
        }
        let read: HashMap<_, _> = read_rpf_tables(&path)?.into_iter().collect();
        for name in [
            TABLE_DIAGRAM_OBJECTS,
            TABLE_DIAGRAM_POINTS,
            TABLE_SAL_PROVENANCE,
            TABLE_MODEL_UPGRADE_AUDIT,
        ] {
            assert_eq!(read[name], tables[name]);
        }
        Ok(())
    }

    #[test]
    fn optional_dependencies_are_explicit() {
        for options in [
            RootWriteOptions {
                include_facts_solved: true,
                ..Default::default()
            },
            RootWriteOptions {
                include_topology_changes: true,
                ..Default::default()
            },
        ] {
            let err = write_schema(&empty_tables(), &options, &HashMap::new()).unwrap_err();
            assert!(err.to_string().contains("requires include_"));
        }
    }

    #[test]
    fn empty_facts_results_clear_only_the_solved_claim() -> Result<()> {
        let path = path("facts");
        let mut tables = empty_tables();
        tables.insert(
            TABLE_FACTS_DEVICES,
            row(
                facts_devices_schema(),
                &[
                    ("device_id", one_dict("D1")),
                    ("device_type", one_dict("smartvalve")),
                    ("status", Arc::new(BooleanArray::from(vec![true]))),
                ],
            )?,
        );
        tables.insert(
            TABLE_FACTS_SOLVED,
            RecordBatch::new_empty(Arc::new(facts_solved_schema())),
        );
        let options = RootWriteOptions {
            include_facts_devices: true,
            include_facts_solved: true,
            ..Default::default()
        };
        let inherited = HashMap::from([
            (METADATA_KEY_FEATURE_FACTS.into(), "false".into()),
            (METADATA_KEY_FEATURE_FACTS_SOLVED.into(), "true".into()),
            (
                METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE.into(),
                "actual_solved".into(),
            ),
        ]);
        write_root_rpf_with_metadata(&path, &tables, &options, &inherited)?;
        let meta = rpf_file_metadata(&path)?;
        assert_eq!(meta[METADATA_KEY_FEATURE_FACTS], "true");
        assert_eq!(
            meta[METADATA_KEY_FACTS_SOLVED_STATE_PRESENCE],
            "not_available"
        );
        assert!(!meta.contains_key(METADATA_KEY_FEATURE_FACTS_SOLVED));
        assert!(!meta.contains_key("rpf.rows.facts_solved"));
        Ok(())
    }

    #[test]
    fn populated_groups_retain_empty_companions_but_cannot_omit_them() -> Result<()> {
        let mut tables = empty_tables();
        let options = RootWriteOptions {
            include_solved_state: true,
            ..Default::default()
        };
        tables.insert(
            TABLE_BUSES_SOLVED,
            row(
                buses_solved_schema(),
                &[
                    ("bus_id", Arc::new(Int32Array::from(vec![1]))),
                    ("provenance", one_dict("seed_only")),
                ],
            )?,
        );
        let meta = HashMap::from([
            (METADATA_KEY_CASE_MODE.into(), "warm_start_planning".into()),
            (
                METADATA_KEY_SOLVED_STATE_PRESENCE.into(),
                "seed_only".into(),
            ),
        ]);
        assert!(write_schema(&tables, &options, &meta).is_err());
        for (name, schema) in solved_state_table_schemas() {
            tables
                .entry(name)
                .or_insert_with(|| RecordBatch::new_empty(Arc::new(schema)));
        }
        let root = write_schema(&tables, &options, &meta)?;
        assert_eq!(root.metadata()["rpf.rows.buses_solved"], "1");
        assert_eq!(root.metadata()["rpf.rows.generators_solved"], "0");
        assert_eq!(root.metadata()["rpf.rows.switched_shunts_solved"], "0");
        assert_eq!(
            root.metadata()[METADATA_KEY_SOLVED_STATE_PRESENCE],
            "seed_only"
        );
        Ok(())
    }

    #[test]
    fn protection_topology_ras_and_island_analysis_round_trip() -> Result<()> {
        let path = path("protection");
        let mut tables = empty_tables();
        tables.insert(
            TABLE_CONTINGENCIES,
            crate::build_contingencies_batch_full(&[crate::ContingencyRow {
                contingency_id: "C1".into(),
                ..Default::default()
            }])?,
        );
        tables.insert(
            TABLE_PROTECTION_CONTINGENCIES,
            row(
                protection_contingencies_schema(),
                &[
                    ("contingency_id", one_dict("C1")),
                    ("protection_group_id", one_dict("G1")),
                    ("scheme_type", one_dict("breaker_failure")),
                    ("topology_change_id", Arc::new(Int32Array::from(vec![7]))),
                    ("data_confidence", one_dict("inferred")),
                ],
            )?,
        );
        tables.insert(
            TABLE_TOPOLOGY_CHANGES,
            row(
                topology_changes_schema(),
                &[
                    ("topology_change_id", Arc::new(Int32Array::from(vec![7]))),
                    ("contingency_id", one_dict("C1")),
                    ("change_type", one_dict("bus_split")),
                    ("provenance", one_dict("declared")),
                ],
            )?,
        );
        tables.insert(
            TABLE_REMEDIAL_ACTION_SCHEMES,
            row(
                remedial_action_schemes_schema(),
                &[
                    ("ras_id", one_dict("RAS1")),
                    ("enabled", Arc::new(BooleanArray::from(vec![true]))),
                    ("data_confidence", one_dict("modeled")),
                ],
            )?,
        );
        tables.insert(
            TABLE_CONTINGENCY_ISLAND_ANALYSIS,
            row(
                contingency_island_analysis_schema(),
                &[
                    ("contingency_id", one_dict("C1")),
                    ("classification", one_dict("included")),
                ],
            )?,
        );
        let options = RootWriteOptions {
            include_protection_contingencies: true,
            include_topology_changes: true,
            include_remedial_action_schemes: true,
            include_contingency_island_analysis: true,
            ..Default::default()
        };
        write_root_rpf(&path, &tables, &options)?;
        let meta = rpf_file_metadata(&path)?;
        assert_eq!(meta[METADATA_KEY_PROTECTION_FIDELITY], "logical");
        assert_eq!(meta[METADATA_KEY_RAS_SCHEMA_MODE], "canonical_v12");
        for key in [
            METADATA_KEY_FEATURE_PROTECTION_CONTINGENCIES,
            METADATA_KEY_FEATURE_TOPOLOGY_CHANGES,
            METADATA_KEY_FEATURE_REMEDIAL_ACTION_SCHEMES,
            METADATA_KEY_FEATURE_CONTINGENCY_ISLAND_ANALYSIS,
        ] {
            assert_eq!(meta[key], "true");
        }
        let read: HashMap<_, _> = read_rpf_tables(&path)?.into_iter().collect();
        assert_eq!(read[TABLE_TOPOLOGY_CHANGES], tables[TABLE_TOPOLOGY_CHANGES]);
        Ok(())
    }

    #[test]
    fn sequence_foreign_keys_are_checked_on_read_and_postwrite() -> Result<()> {
        let path = path("sequences");
        let mut tables = empty_tables();
        let options = RootWriteOptions {
            include_contingency_sequences: true,
            ..Default::default()
        };
        tables.insert(
            TABLE_CONTINGENCY_SEQUENCES,
            crate::build_contingency_sequences_batch(&[crate::ContingencySequenceRow {
                sequence_id: "SEQ1".into(),
                primary_contingency_id: "A".into(),
                secondary_contingency_id: "B".into(),
                ..Default::default()
            }])?,
        );
        let err = write_root_rpf(&path, &tables, &options).unwrap_err();
        assert!(format!("{err:#}").contains("contingenc"), "{err:#}");
        assert!(read_rpf_tables(&path).is_err());
        tables.insert(
            TABLE_CONTINGENCIES,
            crate::build_contingencies_batch_full(&[
                crate::ContingencyRow {
                    contingency_id: "A".into(),
                    ..Default::default()
                },
                crate::ContingencyRow {
                    contingency_id: "B".into(),
                    ..Default::default()
                },
            ])?,
        );
        write_root_rpf(&path, &tables, &options)?;
        assert_eq!(
            rpf_file_metadata(&path)?[METADATA_KEY_FEATURE_CONTINGENCY_SEQUENCES],
            "true"
        );
        assert_eq!(
            summarize_rpf(&path)?.table_rows(TABLE_CONTINGENCY_SEQUENCES),
            Some(1)
        );
        Ok(())
    }
}
