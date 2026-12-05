use std::collections::BTreeSet;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::Args;
use leylinedb::{
    CompleteImportFileUploadInput, CreateGraphGroupInput, CreateGraphInput, CreateImportInput,
    CsvOptions, GetGraphInput, GetImportConnectorInput, GetImportInput, GraphHomeRegion,
    ImportFileSpec, ImportFileStatus, ImportFormat, ImportSource, ImportStatus, LeylineClient,
    ListGraphGroupsInput, S3ImportSource, StartImportFileUploadInput, StartImportInput,
    UploadImportSource,
};
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::client::{ConnectionConfig, call_failed};
use crate::meta::RunMetadata;
use crate::pricing::{self, RateCard};
use crate::snb::{
    DEFAULT_SNAPSHOT_AT, EDGE_SPECS, FkLayout, LocalDatasetFile, NODE_TYPES, PrepareSummary,
    SnapshotCutoff, SnapshotKind, build_import_mappings, default_types, discover_local_files,
    ensure_prepared, missing_types, read_local_headers, read_prepare_manifest,
    resolve_local_dataset, standard_snb_headers,
};
use crate::stats::shown;

/// Where datagen `--mode bi --explode-edges` puts the bulk-load CSVs.
pub const BI_PROJECTED_RELATIVE_PATH: &str =
    "graphs/csv/bi/composite-projected-fk/initial_snapshot";

#[derive(Args, Debug)]
pub struct ImportArgs {
    /// Scale label for reporting (e.g., sf1, sf10, sf100, sf300, sf1000, sf1700).
    #[arg(long)]
    pub scale: String,

    /// Graph display name (defaults to snb-<scale>-<unix_ts>).
    #[arg(long)]
    pub graph_name: Option<String>,

    /// Reuse an existing empty graph ID instead of creating a new one.
    #[arg(long)]
    pub graph_id: Option<String>,

    /// Resume an existing pendingStart upload import ID (requires --graph-id and --local-dir).
    #[arg(long, requires_all = ["graph_id", "local_dir"])]
    pub resume_import_id: Option<String>,

    /// Place newly created graph in this existing graph group ID.
    #[arg(long, conflicts_with = "group_name")]
    pub group_id: Option<String>,

    /// Find or create a graph group by name and place the newly created graph in it.
    #[arg(long)]
    pub group_name: Option<String>,

    /// Home region for newly created graph (us-east-1 or eu-west-1).
    #[arg(long, default_value = "us-east-1")]
    pub home_region: String,

    /// Local LDBC SNB dataset directory (upload mode, ideal for SF1/SF10): the
    /// datagen output directory, or the output of `prepare`. A merged-fk or
    /// raw-mode dataset is prepared into `--staging-dir` first.
    #[arg(long, conflicts_with_all = ["s3_bucket", "s3_role_arn"])]
    pub local_dir: Option<PathBuf>,

    /// Where a merged-fk or raw-mode `--local-dir` is rewritten as projected
    /// CSVs before upload (defaults to data/prepared/<scale>).
    #[arg(long)]
    pub staging_dir: Option<PathBuf>,

    /// For a raw-mode `--local-dir`: keep the rows alive at this instant
    /// (a date, or an RFC 3339 time).
    #[arg(long, default_value = DEFAULT_SNAPSHOT_AT)]
    pub snapshot_at: String,

    /// S3 bucket holding projected-fk LDBC SNB CSVs (in-place S3-source mode, for SF100+).
    #[arg(long, requires_all = ["s3_prefix", "s3_role_arn"])]
    pub s3_bucket: Option<String>,

    /// S3 key prefix: the datagen output directory (the parent of
    /// graphs/csv/bi/composite-projected-fk/), or with --s3-prefix-exact the
    /// directory that holds static/ and dynamic/.
    #[arg(long)]
    pub s3_prefix: Option<String>,

    /// Use --s3-prefix as it is: the directory that holds static/ and dynamic/,
    /// such as an uploaded `prepare` output.
    #[arg(long)]
    pub s3_prefix_exact: bool,

    /// Customer IAM role ARN trusted by Leyline's import connector.
    #[arg(long)]
    pub s3_role_arn: Option<String>,

    /// AWS region of the S3 source bucket (e.g., us-east-1).
    #[arg(long, default_value = "us-east-1")]
    pub s3_region: String,

    /// Comma-separated subset of SNB types (defaults to all 8 node and 23 edge
    /// types). A subset is not the SNB graph: the report says so.
    #[arg(long)]
    pub types: Option<String>,

    /// Concurrent file uploads in local upload mode.
    #[arg(long, default_value_t = 8)]
    pub upload_concurrency: usize,

    /// Poll interval in seconds while waiting for the import job.
    #[arg(long, default_value_t = 5)]
    pub poll_seconds: u64,

    /// Seconds to wait after the import for the graph's stored size to be measured.
    #[arg(long, default_value_t = 120)]
    pub size_wait_seconds: u64,

    /// Path to write the JSON import report.
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Args, Debug)]
pub struct PrepareArgs {
    /// A datagen output directory in the merged-fk layout or in raw mode.
    #[arg(long)]
    pub local_dir: PathBuf,

    /// Directory to write the projected CSVs to. It must be empty, or an earlier output of `prepare`.
    #[arg(long)]
    pub out: PathBuf,

    /// For a raw-mode dataset: keep the rows alive at this instant (a date, or an RFC 3339 time).
    #[arg(long, default_value = DEFAULT_SNAPSHOT_AT)]
    pub snapshot_at: String,
}

#[derive(Serialize)]
pub struct PhaseObservation {
    pub elapsed_seconds: f64,
    pub status: String,
    pub phase: Option<String>,
}

/// What was imported, so a result can be read against the right graph.
#[derive(Serialize)]
pub struct DatasetProvenance {
    /// The layout of the files the import read. Always projected: every edge
    /// type is its own file.
    pub imported_layout: FkLayout,
    /// The layout and mode of the dataset the files came from.
    pub source_layout: Option<FkLayout>,
    pub source_snapshot: Option<SnapshotKind>,
    /// Which rows the graph holds.
    pub snapshot_semantics: String,
    pub node_types_imported: usize,
    pub edge_types_imported: usize,
    /// True when all 8 node and 23 edge types were imported.
    pub complete_topology: bool,
    pub types_missing: Vec<String>,
    pub knows: &'static str,
    /// The rewrite of a merged-fk or raw-mode dataset, when there was one.
    pub prepare: Option<PrepareSummary>,
}

pub const KNOWS_NOTE: &str = "one stored edge per friendship (Person1Id < Person2Id), as datagen writes it; \
     every benchmark query matches it undirected, -[:knows]-";

pub fn snapshot_semantics(kind: SnapshotKind, snapshot_at: Option<&str>) -> String {
    match (kind, snapshot_at) {
        (SnapshotKind::Raw, Some(at)) | (SnapshotKind::Prepared, Some(at)) => format!(
            "rows alive at {at}: created before it and not deleted before it (datagen raw mode, filtered by `prepare`)"
        ),
        (SnapshotKind::Raw, None) => {
            "datagen raw mode, unfiltered: every row of the simulation, deleted ones included"
                .to_string()
        }
        (SnapshotKind::BiInitialSnapshot, _) | (SnapshotKind::Prepared, None) => {
            "datagen bi initial_snapshot: every row created before the bulk-load threshold, \
             rows deleted before it included; the inserts/ and deletes/ batches are not applied"
                .to_string()
        }
    }
}

#[derive(Serialize)]
pub struct ImportReport {
    pub run: RunMetadata,
    pub recorded_at_utc: String,
    pub scale: String,
    pub mode: String,
    pub graph_id: String,
    pub graph_name: String,
    pub home_region: String,
    pub import_id: String,
    pub status: String,
    pub failure_reason: Option<String>,
    pub dataset: DatasetProvenance,
    pub file_count: Option<usize>,
    pub local_source_bytes: Option<u64>,
    pub upload_seconds: Option<f64>,
    pub import_wall_seconds: f64,
    pub billed_source_bytes: Option<u64>,
    pub throughput_mb_per_sec: Option<f64>,
    pub rows_read: Option<u64>,
    pub rows_refused: Option<u64>,
    pub rows_per_sec: Option<f64>,
    pub graph_node_count: Option<u64>,
    pub graph_edge_count: Option<u64>,
    /// Stored bytes of the graph's data, without its indexes.
    pub graph_size_bytes: Option<u64>,
    /// Stored bytes of the graph's indexes.
    pub graph_index_bytes: Option<u64>,
    pub compression_ratio: Option<f64>,
    pub graph_generation: Option<u64>,
    /// What storing the graph (data plus indexes) costs a customer each month, at list price.
    pub estimated_customer_storage_usd_per_month: Option<f64>,
    /// What this import cost a customer, at list price, from the billed source bytes.
    pub estimated_customer_import_usd: Option<f64>,
    pub rate_card: RateCard,
    pub phase_transitions: Vec<PhaseObservation>,
}

/// The customer's monthly storage charge for a graph: its data plus its indexes.
pub fn customer_storage_usd_per_month(
    size_bytes: Option<u64>,
    index_bytes: Option<u64>,
) -> Option<f64> {
    let size = size_bytes?;
    Some(pricing::storage_usd_per_month(
        size + index_bytes.unwrap_or(0),
    ))
}

/// The S3 prefix an in-place import reads, or why it cannot read `given`.
pub fn resolve_s3_prefix(given: &str, exact: bool) -> Result<String> {
    let prefix = given.trim_matches('/');
    if prefix.contains("composite-merged-fk") {
        bail!(
            "'{given}' is a merged-fk layout: 13 of the 23 edge types are columns of the node \
             files, which an in-place import cannot turn into edges. Generate the dataset with \
             datagen/generate_snb.sh (composite-projected-fk), or run `prepare` and upload its output."
        );
    }
    if prefix.split('/').any(|part| part == "raw") {
        bail!(
            "'{given}' is a raw-mode dataset: it holds deleted rows and deletion columns. \
             Run `prepare` on it and upload the output, then pass that prefix with --s3-prefix-exact."
        );
    }
    if exact || prefix.ends_with("initial_snapshot") {
        return Ok(prefix.to_string());
    }
    if prefix.is_empty() {
        return Ok(BI_PROJECTED_RELATIVE_PATH.to_string());
    }
    Ok(format!("{prefix}/{BI_PROJECTED_RELATIVE_PATH}"))
}

fn parse_region(region: &str) -> Result<GraphHomeRegion> {
    match region {
        "us-east-1" => Ok(GraphHomeRegion::UsEast1),
        "eu-west-1" => Ok(GraphHomeRegion::EuWest1),
        other => bail!("unsupported home region '{other}' (expected us-east-1 or eu-west-1)"),
    }
}

pub async fn print_connector(conn: &ConnectionConfig) -> Result<()> {
    let client = conn.build_client(true, 4, 60)?;
    let out = client
        .get_import_connector(
            GetImportConnectorInput::builder()
                .organization_id(conn.organization_id.clone())
                .build()?,
        )
        .await
        .map_err(|err| call_failed("get_import_connector", &err))?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

pub fn run_prepare(args: PrepareArgs) -> Result<()> {
    let dataset = resolve_local_dataset(&args.local_dir)?;
    if !dataset.needs_prepare() {
        bail!(
            "{} is already a projected dataset with no deletion columns: import it as it is",
            dataset.base.display()
        );
    }
    let cutoff = SnapshotCutoff::parse(&args.snapshot_at)?;
    let summary = ensure_prepared(&dataset, &args.out, &cutoff)?;
    println!("{}", serde_json::to_string_pretty(&summary)?);
    eprintln!(
        "Prepared {} node and {} edge types into {}",
        summary.node_types,
        summary.edge_types,
        args.out.display()
    );
    Ok(())
}

/// A presigned URL carries a signature: never print the URL of a failed PUT.
fn put_failed(what: &str, err: reqwest::Error) -> anyhow::Error {
    anyhow::anyhow!("PUT {what} failed: {}", err.without_url())
}

async fn upload_one_file(
    client: &LeylineClient,
    http: &reqwest::Client,
    org_id: &str,
    graph_id: &str,
    import_id: &str,
    file: &LocalDatasetFile,
) -> Result<()> {
    let start_out = client
        .start_import_file_upload(
            StartImportFileUploadInput::builder()
                .organization_id(org_id.to_string())
                .graph_id(graph_id.to_string())
                .import_id(import_id.to_string())
                .file_name(file.upload_name.clone())
                .build()?,
        )
        .await
        .map_err(|err| call_failed("start_import_file_upload", &err))
        .with_context(|| format!("file {}", file.upload_name))?;

    let upload = start_out.upload;
    if let Some(url) = upload.url.value() {
        let bytes = tokio::fs::read(&file.path)
            .await
            .with_context(|| format!("failed to read {}", file.path.display()))?;
        let resp = http
            .put(url.as_str())
            .body(bytes)
            .send()
            .await
            .map_err(|err| put_failed(&file.upload_name, err))?;
        if !resp.status().is_success() {
            bail!(
                "PUT {} returned HTTP {}",
                file.upload_name,
                resp.status().as_u16()
            );
        }
    } else if let Some(parts) = upload.parts.value() {
        let part_size = upload
            .part_size_bytes
            .value()
            .copied()
            .context("multipart upload missing partSizeBytes")? as u64;
        let part_sem = Arc::new(Semaphore::new(8));
        let mut part_tasks = Vec::with_capacity(parts.len());
        for part in parts {
            let permit = part_sem.clone().acquire_owned().await?;
            let part_num = part.part_number as u64;
            let url = part.url.clone();
            let offset = (part_num - 1) * part_size;
            let len = part_size.min(file.size_bytes.saturating_sub(offset)) as usize;
            let path = file.path.clone();
            let name = file.upload_name.clone();
            let http = http.clone();
            part_tasks.push(tokio::spawn(async move {
                let _permit = permit;
                let buf = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
                    let mut f = File::open(&path)?;
                    f.seek(SeekFrom::Start(offset))?;
                    let mut buf = vec![0u8; len];
                    f.read_exact(&mut buf)?;
                    Ok(buf)
                })
                .await??;

                let resp = http
                    .put(url.as_str())
                    .body(buf)
                    .send()
                    .await
                    .map_err(|err| put_failed(&format!("{name} part {part_num}"), err))?;
                if !resp.status().is_success() {
                    bail!(
                        "PUT {name} part {part_num} returned HTTP {}",
                        resp.status().as_u16()
                    );
                }
                Ok::<(), anyhow::Error>(())
            }));
        }
        for t in part_tasks {
            t.await??;
        }
    } else {
        bail!(
            "upload response for {} had neither url nor parts",
            file.upload_name
        );
    }

    client
        .complete_import_file_upload(
            CompleteImportFileUploadInput::builder()
                .organization_id(org_id.to_string())
                .graph_id(graph_id.to_string())
                .import_id(import_id.to_string())
                .file_name(file.upload_name.clone())
                .build()?,
        )
        .await
        .map_err(|err| call_failed("complete_import_file_upload", &err))
        .with_context(|| format!("file {}", file.upload_name))?;

    Ok(())
}

async fn resolve_or_create_group(
    client: &LeylineClient,
    org_id: &str,
    group_name: &str,
) -> Result<String> {
    let mut next_token: Option<String> = None;
    loop {
        let mut builder = ListGraphGroupsInput::builder().organization_id(org_id.to_string());
        if let Some(tok) = next_token.take() {
            builder = builder.next_token(tok);
        }
        let page = client
            .list_graph_groups(builder.build()?)
            .await
            .map_err(|err| call_failed("list_graph_groups", &err))?;
        if let Some(found) = page.groups.into_iter().find(|g| g.name == group_name) {
            eprintln!("Using existing graph group {} ({})", found.id, found.name);
            return Ok(found.id);
        }
        match page.next_token.value() {
            Some(tok) if !tok.is_empty() => next_token = Some(tok.clone()),
            _ => break,
        }
    }

    let created = client
        .create_graph_group(
            CreateGraphGroupInput::builder()
                .organization_id(org_id.to_string())
                .name(group_name.to_string())
                .description(format!("Benchmark graphs ({group_name})"))
                .build()?,
        )
        .await
        .map_err(|err| call_failed("create_graph_group", &err))?;
    eprintln!(
        "Created graph group {} ({})",
        created.group.id, created.group.name
    );
    Ok(created.group.id)
}

/// The local files to upload, with what they are.
struct LocalPlan {
    files: Vec<LocalDatasetFile>,
    source_layout: FkLayout,
    source_snapshot: SnapshotKind,
    snapshot_at: Option<String>,
    prepare: Option<PrepareSummary>,
}

/// Find the dataset under `local_dir`, and rewrite it as projected CSVs first
/// when it is merged-fk or raw mode.
fn plan_local_import(
    local_dir: &Path,
    staging_dir: &Path,
    snapshot_at: &str,
    types: &BTreeSet<String>,
) -> Result<LocalPlan> {
    let source = resolve_local_dataset(local_dir)?;
    let (base, manifest) = if source.needs_prepare() {
        let cutoff = SnapshotCutoff::parse(snapshot_at)?;
        let summary = ensure_prepared(&source, staging_dir, &cutoff)?;
        (staging_dir.to_path_buf(), Some(summary))
    } else {
        // A directory `prepare` wrote says what it was made from. Its manifest
        // must be readable: without it the report would call rows cut at a
        // snapshot instant a bi initial snapshot.
        let manifest = read_prepare_manifest(&source.base)?;
        (source.base.clone(), manifest)
    };
    let (source_layout, source_snapshot, snapshot_at) = match &manifest {
        Some(m) => (m.source_layout, m.source_snapshot, m.snapshot_at.clone()),
        None => (source.layout, source.snapshot, None),
    };
    Ok(LocalPlan {
        files: discover_local_files(&base, types)?,
        source_layout,
        source_snapshot,
        snapshot_at,
        prepare: manifest,
    })
}

pub async fn run_import(conn: &ConnectionConfig, args: ImportArgs) -> Result<()> {
    if args.local_dir.is_none() && args.s3_bucket.is_none() {
        bail!(
            "specify either --local-dir (upload mode) or --s3-bucket + --s3-prefix + --s3-role-arn (S3-source mode)"
        );
    }

    let all_types = default_types();
    let types: BTreeSet<String> = match &args.types {
        Some(list) => list
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect(),
        None => all_types.clone(),
    };
    if let Some(unknown) = types.iter().find(|t| !all_types.contains(*t)) {
        bail!("'{unknown}' is not an SNB node or edge type");
    }
    let types_missing: Vec<String> = all_types.difference(&types).cloned().collect();
    let node_types_imported = NODE_TYPES.iter().filter(|t| types.contains(**t)).count();
    let edge_types_imported = EDGE_SPECS.iter().filter(|e| types.contains(e.dir)).count();

    // Read the local dataset before anything is created, so a dataset that
    // cannot be imported costs nothing.
    let local_plan = match &args.local_dir {
        Some(local_dir) => {
            let staging = args
                .staging_dir
                .clone()
                .unwrap_or_else(|| PathBuf::from("data/prepared").join(&args.scale));
            // Preparing a dataset reads and writes every file: keep it off the
            // async workers.
            Some(tokio::task::block_in_place(|| {
                plan_local_import(local_dir, &staging, &args.snapshot_at, &types)
            })?)
        }
        None => None,
    };

    let (mode, source, mappings, local_files, local_source_bytes, dataset) =
        if let Some(plan) = local_plan {
            let total_bytes: u64 = plan.files.iter().map(|f| f.size_bytes).sum();
            let headers = read_local_headers(&plan.files)?;
            let absent = missing_types(&headers, &types);
            if !absent.is_empty() {
                bail!(
                    "the dataset has no files for {}: the import would build a graph without them",
                    absent.join(", ")
                );
            }
            let mappings = build_import_mappings(&headers, false)?;
            let specs: Vec<ImportFileSpec> = plan
                .files
                .iter()
                .map(|f| {
                    ImportFileSpec::builder()
                        .name(f.upload_name.clone())
                        .size_bytes(f.size_bytes as i64)
                        .build()
                })
                .collect::<std::result::Result<_, _>>()?;
            let source = ImportSource::Upload(UploadImportSource::builder().files(specs).build()?);
            eprintln!(
                "Discovered {} files ({:.2} MB) across {} types",
                plan.files.len(),
                total_bytes as f64 / 1e6,
                headers.len()
            );
            let dataset = DatasetProvenance {
                imported_layout: FkLayout::CompositeProjectedFk,
                source_layout: Some(plan.source_layout),
                source_snapshot: Some(plan.source_snapshot),
                snapshot_semantics: snapshot_semantics(
                    plan.source_snapshot,
                    plan.snapshot_at.as_deref(),
                ),
                node_types_imported,
                edge_types_imported,
                complete_topology: types_missing.is_empty(),
                types_missing: types_missing.clone(),
                knows: KNOWS_NOTE,
                prepare: plan.prepare,
            };
            (
                "upload".to_string(),
                source,
                mappings,
                Some(plan.files),
                Some(total_bytes),
                dataset,
            )
        } else {
            let bucket = args.s3_bucket.clone().unwrap();
            let prefix = resolve_s3_prefix(
                args.s3_prefix.as_deref().unwrap_or_default(),
                args.s3_prefix_exact,
            )?;
            let role_arn = args.s3_role_arn.clone().unwrap();
            let headers = standard_snb_headers(&types)?;
            let mappings = build_import_mappings(&headers, true)?;
            eprintln!("Importing in place from the S3 prefix {prefix}/");
            let source = ImportSource::S3(
                S3ImportSource::builder()
                    .bucket(bucket)
                    .prefix(prefix)
                    .role_arn(role_arn)
                    .region(args.s3_region.clone())
                    .build()?,
            );
            let dataset = DatasetProvenance {
                imported_layout: FkLayout::CompositeProjectedFk,
                // The bucket is not read by this tool: these describe what the prefix must hold.
                source_layout: None,
                source_snapshot: None,
                snapshot_semantics: if args.s3_prefix_exact {
                    "the projected CSVs under --s3-prefix, as uploaded; not inspected by this tool"
                        .to_string()
                } else {
                    snapshot_semantics(SnapshotKind::BiInitialSnapshot, None)
                },
                node_types_imported,
                edge_types_imported,
                complete_topology: types_missing.is_empty(),
                types_missing: types_missing.clone(),
                knows: KNOWS_NOTE,
                prepare: None,
            };
            (
                "s3_source".to_string(),
                source,
                mappings,
                None,
                None,
                dataset,
            )
        };

    let client = conn.build_client(true, args.upload_concurrency.max(8), 120)?;
    let graph_name = args
        .graph_name
        .clone()
        .unwrap_or_else(|| format!("snb-{}-{}", args.scale, Utc::now().timestamp()));

    let resolved_group_id = match (&args.group_id, &args.group_name) {
        (Some(id), _) => Some(id.clone()),
        (None, Some(name)) => {
            Some(resolve_or_create_group(&client, &conn.organization_id, name).await?)
        }
        (None, None) => None,
    };

    let graph_id = match &args.graph_id {
        Some(id) => id.clone(),
        None => {
            let mut builder = CreateGraphInput::builder()
                .organization_id(conn.organization_id.clone())
                .name(graph_name.clone())
                .description(format!("LDBC SNB {} benchmark graph", args.scale))
                .home_region(parse_region(&args.home_region)?);
            if let Some(gid) = &resolved_group_id {
                builder = builder.group_id(gid.clone());
            }
            let out = client
                .create_graph(builder.build()?)
                .await
                .map_err(|err| call_failed("create_graph", &err))?;
            eprintln!("Created graph {} ({})", out.graph.id, out.graph.name);
            out.graph.id
        }
    };

    let (import_id, pending_files) = if let Some(existing_id) = &args.resume_import_id {
        let job = client
            .get_import(
                GetImportInput::builder()
                    .organization_id(conn.organization_id.clone())
                    .graph_id(graph_id.clone())
                    .import_id(existing_id.clone())
                    .build()?,
            )
            .await
            .map_err(|err| call_failed("get_import for --resume-import-id", &err))?
            .import;
        let uploaded_names: BTreeSet<String> = match &job.source {
            leylinedb::ImportSourceState::Upload(up) => up
                .files
                .iter()
                .filter(|f| f.status == ImportFileStatus::Uploaded)
                .map(|f| f.name.clone())
                .collect(),
            _ => BTreeSet::new(),
        };
        let remaining: Option<Vec<LocalDatasetFile>> = local_files.map(|fs| {
            fs.into_iter()
                .filter(|f| !uploaded_names.contains(&f.upload_name))
                .collect()
        });
        eprintln!(
            "Resuming import {existing_id}: {} files already uploaded, {} remaining",
            uploaded_names.len(),
            remaining.as_ref().map(Vec::len).unwrap_or(0)
        );
        (existing_id.clone(), remaining)
    } else {
        let created = client
            .create_import(
                CreateImportInput::builder()
                    .organization_id(conn.organization_id.clone())
                    .graph_id(graph_id.clone())
                    .format(ImportFormat::Csv)
                    .csv(CsvOptions::builder().delimiter("|".to_string()).build())
                    .mappings(mappings)
                    .source(source)
                    .build()?,
            )
            .await
            .map_err(|err| call_failed("create_import", &err))?;

        let import_id = created.import.id.clone();
        eprintln!("Created import {import_id} (mode={mode})");
        (import_id, local_files)
    };

    let mut upload_seconds = None;
    let file_count = pending_files.as_ref().map(Vec::len);

    if let Some(files) = pending_files
        && !files.is_empty()
    {
        let upload_start = Instant::now();
        let sem = Arc::new(Semaphore::new(args.upload_concurrency.max(1)));
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(600))
            .build()?;
        let mut tasks = Vec::with_capacity(files.len());
        for f in files {
            let permit = sem.clone().acquire_owned().await?;
            let client = client.clone();
            let http = http.clone();
            let org = conn.organization_id.clone();
            let gid = graph_id.clone();
            let iid = import_id.clone();
            tasks.push(tokio::spawn(async move {
                let _permit = permit;
                let fname = f.upload_name.clone();
                let mb = f.size_bytes as f64 / 1e6;
                upload_one_file(&client, &http, &org, &gid, &iid, &f).await?;
                eprintln!("  uploaded {fname} ({mb:.1} MB)");
                Ok::<(), anyhow::Error>(())
            }));
        }
        for t in tasks {
            t.await??;
        }
        let elapsed = upload_start.elapsed().as_secs_f64();
        eprintln!("Uploaded files in {elapsed:.1}s");
        upload_seconds = Some(elapsed);
    }

    client
        .start_import(
            StartImportInput::builder()
                .organization_id(conn.organization_id.clone())
                .graph_id(graph_id.clone())
                .import_id(import_id.clone())
                .build()?,
        )
        .await
        .map_err(|err| call_failed("start_import", &err))?;

    let import_start = Instant::now();
    let mut last_line = String::new();
    let mut phase_transitions = Vec::new();
    let mut last_phase_key = String::new();
    let final_job = loop {
        tokio::time::sleep(Duration::from_secs(args.poll_seconds)).await;
        let out = client
            .get_import(
                GetImportInput::builder()
                    .organization_id(conn.organization_id.clone())
                    .graph_id(graph_id.clone())
                    .import_id(import_id.clone())
                    .build()?,
            )
            .await
            .map_err(|err| call_failed("get_import", &err))?;
        let job = out.import;
        let elapsed = import_start.elapsed().as_secs_f64();
        let phase_str = job.phase.value().map(|p| p.as_str().to_string());
        let phase_key = format!("{}|{:?}", job.status.as_str(), phase_str);
        if phase_key != last_phase_key {
            phase_transitions.push(PhaseObservation {
                elapsed_seconds: elapsed,
                status: job.status.as_str().to_string(),
                phase: phase_str.clone(),
            });
            last_phase_key = phase_key;
        }
        let counts = job.counts.value();
        let count =
            |pick: fn(&leylinedb::ImportCounts) -> Option<&i64>| shown(counts.and_then(pick));
        let line = format!(
            "status={} phase={} rows_read={} rows_refused={} nodes={} edges={}",
            job.status.as_str(),
            phase_str.as_deref().unwrap_or("n/a"),
            count(|c| c.rows_read.value()),
            count(|c| c.rows_refused.value()),
            count(|c| c.nodes.value()),
            count(|c| c.edges.value()),
        );
        if line != last_line {
            eprintln!("  {:6.0}s {}", elapsed, line);
            last_line = line;
        }
        match job.status {
            ImportStatus::Done | ImportStatus::Failed | ImportStatus::Cancelled => break job,
            _ => {}
        }
    };

    let import_wall_seconds = import_start.elapsed().as_secs_f64();
    let billed_source_bytes = final_job
        .billed_source_bytes
        .value()
        .map(|v| (*v).max(0) as u64);
    let source_bytes_for_rate = billed_source_bytes.or(local_source_bytes);
    let throughput_mb_per_sec =
        source_bytes_for_rate.map(|b| (b as f64 / 1e6) / import_wall_seconds.max(0.001));

    let mut graph_node_count = None;
    let mut graph_edge_count = None;
    let mut graph_size_bytes = None;
    let mut graph_index_bytes = None;
    let mut graph_generation = None;
    if matches!(final_job.status, ImportStatus::Done) {
        // The stored size is measured a little after the import ends.
        let size_deadline = Instant::now() + Duration::from_secs(args.size_wait_seconds);
        loop {
            let g = client
                .get_graph(
                    GetGraphInput::builder()
                        .organization_id(conn.organization_id.clone())
                        .graph_id(graph_id.clone())
                        .build()?,
                )
                .await
                .map_err(|err| call_failed("get_graph", &err))?
                .graph;
            graph_node_count = Some(g.node_count.max(0) as u64);
            graph_edge_count = Some(g.edge_count.max(0) as u64);
            graph_generation = Some(g.generation.max(0) as u64);
            graph_size_bytes = g.size_bytes.value().map(|v| (*v).max(0) as u64);
            graph_index_bytes = g.index_bytes.value().map(|v| (*v).max(0) as u64);
            if graph_size_bytes.is_some() || Instant::now() >= size_deadline {
                break;
            }
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }

    let counts = final_job.counts.value();
    let rows_read = counts.and_then(|c| c.rows_read.value().map(|v| (*v).max(0) as u64));
    let rows_refused = counts.and_then(|c| c.rows_refused.value().map(|v| (*v).max(0) as u64));
    let rows_per_sec = rows_read.map(|r| r as f64 / import_wall_seconds.max(0.001));
    let compression_ratio = match (source_bytes_for_rate, graph_size_bytes) {
        (Some(src), Some(sz)) if sz > 0 => Some(src as f64 / sz as f64),
        _ => None,
    };

    let run = RunMetadata::new(conn.probe_http_protocol().await);
    let report = ImportReport {
        recorded_at_utc: run.recorded_at_utc.clone(),
        run,
        scale: args.scale,
        mode,
        graph_id,
        graph_name,
        home_region: args.home_region,
        import_id,
        status: final_job.status.as_str().to_string(),
        failure_reason: final_job
            .failure_reason
            .value()
            .map(|r| r.as_str().to_string()),
        dataset,
        file_count,
        local_source_bytes,
        upload_seconds,
        import_wall_seconds,
        billed_source_bytes,
        throughput_mb_per_sec,
        rows_read,
        rows_refused,
        rows_per_sec,
        graph_node_count,
        graph_edge_count,
        graph_size_bytes,
        graph_index_bytes,
        compression_ratio,
        graph_generation,
        estimated_customer_storage_usd_per_month: customer_storage_usd_per_month(
            graph_size_bytes,
            graph_index_bytes,
        ),
        estimated_customer_import_usd: source_bytes_for_rate.map(pricing::import_usd),
        rate_card: RateCard::published(),
        phase_transitions,
    };

    let json = serde_json::to_string_pretty(&report)?;
    if let Some(out_path) = &args.out {
        write_json_file(out_path, &json)?;
        eprintln!("Saved import report to {}", out_path.display());
    }
    println!("{json}");

    if !matches!(final_job.status, ImportStatus::Done) {
        bail!("import ended with status {}", final_job.status.as_str());
    }
    Ok(())
}

pub fn write_json_file(path: &Path, contents: &str) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(path, contents)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn storage_is_priced_at_the_customer_rate_for_data_plus_indexes() {
        // 10 GB of data and 2 GB of indexes: $1.20 a month at $0.10 per GB-month.
        let usd =
            customer_storage_usd_per_month(Some(10_000_000_000), Some(2_000_000_000)).unwrap();
        assert!((usd - 1.20).abs() < 1e-9, "{usd}");
        // A raw object-storage rate is about 4.3 times lower, and is not what a customer pays.
        let object_storage_rate = 10.0 * 0.023;
        assert!(usd > 4.0 * object_storage_rate);

        let no_index = customer_storage_usd_per_month(Some(1_000_000_000), None).unwrap();
        assert!((no_index - 0.10).abs() < 1e-12);
        // Not measured yet: no estimate, rather than a free graph.
        assert_eq!(customer_storage_usd_per_month(None, Some(5)), None);
    }

    #[test]
    fn import_is_priced_per_billed_source_gigabyte() {
        // SF100 raw CSV is about 100 GB: $2.00 at $0.02 per GB.
        assert!((pricing::import_usd(100_000_000_000) - 2.0).abs() < 1e-9);
        let card = RateCard::published();
        assert_eq!(card.storage_usd_per_gb_month, 0.10);
        assert_eq!(card.import_usd_per_gb, 0.02);
        assert_eq!(card.read_unit_usd_per_million, 0.04);
        assert_eq!(card.read_request_usd_per_million, 3.00);
    }

    #[test]
    fn the_report_names_customer_prices_not_an_idle_cost() {
        let report = ImportReport {
            run: RunMetadata::offline(),
            recorded_at_utc: String::new(),
            scale: "sf1".to_string(),
            mode: "upload".to_string(),
            graph_id: "g".to_string(),
            graph_name: "n".to_string(),
            home_region: "us-east-1".to_string(),
            import_id: "i".to_string(),
            status: "done".to_string(),
            failure_reason: None,
            dataset: DatasetProvenance {
                imported_layout: FkLayout::CompositeProjectedFk,
                source_layout: Some(FkLayout::CompositeProjectedFk),
                source_snapshot: Some(SnapshotKind::BiInitialSnapshot),
                snapshot_semantics: snapshot_semantics(SnapshotKind::BiInitialSnapshot, None),
                node_types_imported: 8,
                edge_types_imported: 23,
                complete_topology: true,
                types_missing: Vec::new(),
                knows: KNOWS_NOTE,
                prepare: None,
            },
            file_count: Some(31),
            local_source_bytes: Some(1_000_000_000),
            upload_seconds: None,
            import_wall_seconds: 60.0,
            billed_source_bytes: Some(1_000_000_000),
            throughput_mb_per_sec: None,
            rows_read: None,
            rows_refused: None,
            rows_per_sec: None,
            graph_node_count: None,
            graph_edge_count: None,
            graph_size_bytes: Some(400_000_000),
            graph_index_bytes: Some(100_000_000),
            compression_ratio: None,
            graph_generation: None,
            estimated_customer_storage_usd_per_month: customer_storage_usd_per_month(
                Some(400_000_000),
                Some(100_000_000),
            ),
            estimated_customer_import_usd: Some(pricing::import_usd(1_000_000_000)),
            rate_card: RateCard::published(),
            phase_transitions: Vec::new(),
        };
        let json: serde_json::Value = serde_json::to_value(&report).unwrap();
        assert_eq!(json["estimated_customer_storage_usd_per_month"], 0.05);
        assert_eq!(json["estimated_customer_import_usd"], 0.02);
        assert_eq!(json["rate_card"]["storage_usd_per_gb_month"], 0.10);
        assert!(json.get("estimated_idle_usd_per_month").is_none());
        assert_eq!(json["dataset"]["imported_layout"], "composite-projected-fk");
        assert_eq!(json["dataset"]["edge_types_imported"], 23);
        assert_eq!(json["run"]["cli_version"], env!("CARGO_PKG_VERSION"));
        assert!(!json.to_string().contains("0.023"));
    }

    #[test]
    fn s3_prefix_points_at_the_projected_bulk_load_directory() {
        assert_eq!(
            resolve_s3_prefix("snb/sf100/", false).unwrap(),
            "snb/sf100/graphs/csv/bi/composite-projected-fk/initial_snapshot"
        );
        assert_eq!(
            resolve_s3_prefix(
                "snb/sf100/graphs/csv/bi/composite-projected-fk/initial_snapshot/",
                false
            )
            .unwrap(),
            "snb/sf100/graphs/csv/bi/composite-projected-fk/initial_snapshot"
        );
        assert_eq!(
            resolve_s3_prefix("prepared/sf100", true).unwrap(),
            "prepared/sf100"
        );
        assert_eq!(
            resolve_s3_prefix("", false).unwrap(),
            BI_PROJECTED_RELATIVE_PATH
        );
    }

    #[test]
    fn s3_import_refuses_layouts_that_would_lose_edges_or_keep_deleted_rows() {
        let merged =
            resolve_s3_prefix("snb/graphs/csv/raw/composite-merged-fk", false).unwrap_err();
        assert!(format!("{merged}").contains("13 of the 23 edge types"));
        let merged_exact = resolve_s3_prefix(
            "snb/graphs/csv/bi/composite-merged-fk/initial_snapshot",
            true,
        );
        assert!(merged_exact.is_err());
        let raw = resolve_s3_prefix("snb/graphs/csv/raw/composite-projected-fk", true).unwrap_err();
        assert!(format!("{raw}").contains("deleted rows"));
        // A bucket folder that merely contains the letters "raw" is fine.
        assert!(resolve_s3_prefix("drawings/snb", false).is_ok());
    }

    #[test]
    fn a_local_import_reports_what_its_files_were_made_from() {
        use crate::snb::test_support::{TempDir, write_raw_projected};
        let src = TempDir::new("plan-src");
        let staging = TempDir::new("plan-staging");
        write_raw_projected(&src);
        let types = default_types();
        let at = "2013-01-01T00:00:00.000+00:00";

        // A raw dataset is prepared into the staging directory first.
        let plan = plan_local_import(src.path(), staging.path(), "2013-01-01", &types).unwrap();
        assert_eq!(plan.source_layout, FkLayout::CompositeProjectedFk);
        assert_eq!(plan.source_snapshot, SnapshotKind::Raw);
        assert_eq!(plan.snapshot_at.as_deref(), Some(at));
        assert_eq!(plan.files.len(), 31);
        assert!(
            plan.files
                .iter()
                .all(|f| f.path.starts_with(staging.path()))
        );
        assert!(plan.prepare.is_some());

        // The prepared directory given as --local-dir still says it was cut
        // from raw data, at which instant.
        let other_staging = TempDir::new("plan-unused");
        let again =
            plan_local_import(staging.path(), other_staging.path(), "2099-01-01", &types).unwrap();
        assert_eq!(again.source_snapshot, SnapshotKind::Raw);
        assert_eq!(again.snapshot_at.as_deref(), Some(at));
        assert_eq!(again.prepare, plan.prepare);
        let semantics = snapshot_semantics(again.source_snapshot, again.snapshot_at.as_deref());
        assert!(semantics.contains("alive at 2013-01-01"), "{semantics}");

        // A manifest that cannot be read is refused, not guessed around.
        std::fs::write(staging.path().join("prepared.json"), "{").unwrap();
        let err = plan_local_import(staging.path(), other_staging.path(), "2013-01-01", &types)
            .err()
            .unwrap();
        assert!(
            format!("{err:#}").contains("run `prepare` again"),
            "{err:#}"
        );

        // An interrupted prepare is not a dataset.
        std::fs::remove_file(staging.path().join("prepared.json")).unwrap();
        std::fs::write(staging.path().join(".prepare-in-progress"), "").unwrap();
        let err = plan_local_import(staging.path(), other_staging.path(), "2013-01-01", &types)
            .err()
            .unwrap();
        assert!(format!("{err:#}").contains("interrupted"), "{err:#}");
    }

    #[test]
    fn snapshot_semantics_say_what_rows_the_graph_holds() {
        let bi = snapshot_semantics(SnapshotKind::BiInitialSnapshot, None);
        assert!(bi.contains("rows deleted before it included"));
        let cut = snapshot_semantics(SnapshotKind::Raw, Some("2013-01-01T00:00:00.000+00:00"));
        assert!(cut.contains("alive at 2013-01-01T00:00:00.000+00:00"));
        // A prepared copy of a bi merged-fk dataset keeps the bi semantics.
        assert_eq!(snapshot_semantics(SnapshotKind::Prepared, None), bi);
    }
}
