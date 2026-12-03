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
    ImportFileSpec, ImportFormat, ImportSource, ImportStatus, LeylineClient, ListGraphGroupsInput,
    S3ImportSource, StartImportFileUploadInput, StartImportInput, UploadImportSource,
};
use serde::Serialize;
use tokio::sync::Semaphore;

use crate::client::ConnectionConfig;
use crate::snb::{
    LocalDatasetFile, RAW_RELATIVE_PATH, build_import_mappings, default_types,
    discover_local_files, read_local_headers, standard_snb_headers,
};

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

    /// Local LDBC SNB dataset directory (upload mode, ideal for SF1/SF10).
    #[arg(long, conflicts_with_all = ["s3_bucket", "s3_role_arn"])]
    pub local_dir: Option<PathBuf>,

    /// S3 bucket containing LDBC SNB raw CSVs (in-place S3-source mode, for SF100+).
    #[arg(long, requires_all = ["s3_prefix", "s3_role_arn"])]
    pub s3_bucket: Option<String>,

    /// S3 key prefix (parent of graphs/csv/raw/composite-merged-fk/ or exact raw directory).
    #[arg(long)]
    pub s3_prefix: Option<String>,

    /// Customer IAM role ARN trusted by Leyline's import connector.
    #[arg(long)]
    pub s3_role_arn: Option<String>,

    /// AWS region of the S3 source bucket (e.g., us-east-1).
    #[arg(long, default_value = "us-east-1")]
    pub s3_region: String,

    /// Comma-separated subset of SNB entity/edge types (defaults to all 18 SNB types).
    #[arg(long)]
    pub types: Option<String>,

    /// Concurrent file uploads in local upload mode.
    #[arg(long, default_value_t = 8)]
    pub upload_concurrency: usize,

    /// Poll interval in seconds while waiting for the import job.
    #[arg(long, default_value_t = 5)]
    pub poll_seconds: u64,

    /// Path to write the JSON import report.
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct PhaseObservation {
    pub elapsed_seconds: f64,
    pub status: String,
    pub phase: Option<String>,
}

#[derive(Serialize)]
pub struct ImportReport {
    pub recorded_at_utc: String,
    pub scale: String,
    pub mode: String,
    pub graph_id: String,
    pub graph_name: String,
    pub home_region: String,
    pub import_id: String,
    pub status: String,
    pub failure_reason: Option<String>,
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
    pub graph_size_bytes: Option<u64>,
    pub compression_ratio: Option<f64>,
    pub graph_generation: Option<u64>,
    pub estimated_idle_usd_per_month: Option<f64>,
    pub phase_transitions: Vec<PhaseObservation>,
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
        .await?;
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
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
        .with_context(|| format!("start_import_file_upload failed for {}", file.upload_name))?;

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
            .with_context(|| format!("PUT failed for {}", file.upload_name))?;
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
                    .with_context(|| format!("PUT {name} part {part_num} failed"))?;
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
        .with_context(|| {
            format!(
                "complete_import_file_upload failed for {}",
                file.upload_name
            )
        })?;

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
            .context("list_graph_groups failed")?;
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
        .with_context(|| format!("create_graph_group('{group_name}') failed"))?;
    eprintln!(
        "Created graph group {} ({})",
        created.group.id, created.group.name
    );
    Ok(created.group.id)
}

pub async fn run_import(conn: &ConnectionConfig, args: ImportArgs) -> Result<()> {
    if args.local_dir.is_none() && args.s3_bucket.is_none() {
        bail!(
            "specify either --local-dir (upload mode) or --s3-bucket + --s3-prefix + --s3-role-arn (S3-source mode)"
        );
    }

    let types: BTreeSet<String> = match &args.types {
        Some(list) => list
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(String::from)
            .collect(),
        None => default_types(),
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
                .context("create_graph failed")?;
            eprintln!("Created graph {} ({})", out.graph.id, out.graph.name);
            out.graph.id
        }
    };

    let (mode, source, mappings, local_files, local_source_bytes) =
        if let Some(local_dir) = &args.local_dir {
            let files = discover_local_files(local_dir, &types)?;
            let total_bytes: u64 = files.iter().map(|f| f.size_bytes).sum();
            let headers = read_local_headers(&files)?;
            let mappings = build_import_mappings(&headers, false)?;
            let specs: Vec<ImportFileSpec> = files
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
                files.len(),
                total_bytes as f64 / 1e6,
                headers.len()
            );
            (
                "upload".to_string(),
                source,
                mappings,
                Some(files),
                Some(total_bytes),
            )
        } else {
            let bucket = args.s3_bucket.clone().unwrap();
            let raw_prefix = args.s3_prefix.clone().unwrap();
            let prefix = if raw_prefix
                .trim_end_matches('/')
                .ends_with("composite-merged-fk")
            {
                raw_prefix.trim_end_matches('/').to_string()
            } else {
                format!("{}/{}", raw_prefix.trim_end_matches('/'), RAW_RELATIVE_PATH)
            };
            let role_arn = args.s3_role_arn.clone().unwrap();
            let headers = standard_snb_headers(&types);
            let mappings = build_import_mappings(&headers, true)?;
            let source = ImportSource::S3(
                S3ImportSource::builder()
                    .bucket(bucket)
                    .prefix(prefix)
                    .role_arn(role_arn)
                    .region(args.s3_region.clone())
                    .build()?,
            );
            ("s3_source".to_string(), source, mappings, None, None)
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
            .context("get_import failed for --resume-import-id")?
            .import;
        let uploaded_names: BTreeSet<String> = match &job.source {
            leylinedb::ImportSourceState::Upload(up) => up
                .files
                .iter()
                .filter(|f| format!("{:?}", f.status).eq_ignore_ascii_case("uploaded"))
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
            .context("create_import failed")?;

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
        .context("start_import failed")?;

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
            .context("get_import failed")?;
        let job = out.import;
        let elapsed = import_start.elapsed().as_secs_f64();
        let phase_str = job.phase.value().map(|p| format!("{p:?}"));
        let phase_key = format!("{:?}|{:?}", job.status, phase_str);
        if phase_key != last_phase_key {
            phase_transitions.push(PhaseObservation {
                elapsed_seconds: elapsed,
                status: format!("{:?}", job.status),
                phase: phase_str,
            });
            last_phase_key = phase_key;
        }
        let line = format!(
            "status={:?} phase={:?} counts={:?}",
            job.status,
            job.phase.value(),
            job.counts.value()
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
    let billed_source_bytes = final_job.billed_source_bytes.value().map(|v| *v as u64);
    let source_bytes_for_rate = billed_source_bytes.or(local_source_bytes);
    let throughput_mb_per_sec =
        source_bytes_for_rate.map(|b| (b as f64 / 1e6) / import_wall_seconds.max(0.001));

    let (graph_node_count, graph_edge_count, graph_size_bytes, graph_generation) =
        if matches!(final_job.status, ImportStatus::Done) {
            let g = client
                .get_graph(
                    GetGraphInput::builder()
                        .organization_id(conn.organization_id.clone())
                        .graph_id(graph_id.clone())
                        .build()?,
                )
                .await
                .context("get_graph failed")?
                .graph;
            (
                Some(g.node_count as u64),
                Some(g.edge_count as u64),
                g.size_bytes.value().map(|v| *v as u64),
                Some(g.generation as u64),
            )
        } else {
            (None, None, None, None)
        };

    // Rough idle S3 storage reference ($0.023/GB-month standard S3 rate).
    let estimated_idle_usd_per_month = graph_size_bytes.map(|b| (b as f64 / 1e9) * 0.023);

    let counts = final_job.counts.value();
    let rows_read = counts.and_then(|c| c.rows_read.value().map(|v| *v as u64));
    let rows_refused = counts.and_then(|c| c.rows_refused.value().map(|v| *v as u64));
    let rows_per_sec = rows_read.map(|r| r as f64 / import_wall_seconds.max(0.001));
    let compression_ratio = match (source_bytes_for_rate, graph_size_bytes) {
        (Some(src), Some(sz)) if sz > 0 => Some(src as f64 / sz as f64),
        _ => None,
    };

    let report = ImportReport {
        recorded_at_utc: Utc::now().to_rfc3339(),
        scale: args.scale,
        mode,
        graph_id,
        graph_name,
        home_region: args.home_region,
        import_id,
        status: format!("{:?}", final_job.status),
        failure_reason: final_job.failure_reason.value().map(|r| format!("{r:?}")),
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
        compression_ratio,
        graph_generation,
        estimated_idle_usd_per_month,
        phase_transitions,
    };

    let json = serde_json::to_string_pretty(&report)?;
    if let Some(out_path) = &args.out {
        write_json_file(out_path, &json)?;
        eprintln!("Saved import report to {}", out_path.display());
    }
    println!("{json}");

    if !matches!(final_job.status, ImportStatus::Done) {
        bail!("import ended with status {:?}", final_job.status);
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
