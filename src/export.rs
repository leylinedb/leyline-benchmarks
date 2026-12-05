//! Timing a whole-graph export to the caller's own S3 bucket.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Result, bail};
use clap::Args;
use leylinedb::{
    CreateExportInput, CustomerS3ExportDestination, ExportDestination, ExportFormat, ExportStatus,
    GetExportInput, GetGraphInput, StartExportInput,
};
use serde::Serialize;

use crate::client::{ConnectionConfig, call_failed};
use crate::import::write_json_file;
use crate::jobs::seconds_between;
use crate::meta::RunMetadata;
use crate::pricing::{self, RateCard};
use crate::stats::shown;

#[derive(Args, Debug)]
pub struct ExportArgs {
    /// Graph ID to export.
    #[arg(long)]
    pub graph_id: String,

    /// Scale label for reporting (e.g., sf1, sf10, sf100).
    #[arg(long)]
    pub scale: String,

    /// The S3 bucket, in your account, the export is written to.
    #[arg(long)]
    pub s3_bucket: String,

    /// Key prefix the files are written under. Use a new prefix for every run.
    #[arg(long)]
    pub s3_prefix: Option<String>,

    /// The IAM role in your account that Leyline assumes to write to the bucket.
    /// It is sent to the service and never written to the report.
    #[arg(long)]
    pub s3_role_arn: String,

    /// The bucket's region, when it is not the region the export runs in.
    #[arg(long)]
    pub s3_region: Option<String>,

    /// Poll interval in seconds while waiting for the export.
    #[arg(long, default_value_t = 5)]
    pub poll_seconds: u64,

    /// Seconds to wait for the export before giving up on it.
    #[arg(long, default_value_t = 86_400)]
    pub timeout_seconds: u64,

    /// Path to write the JSON export report.
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct ExportTransition {
    pub elapsed_seconds: f64,
    pub status: String,
    pub nodes_written: Option<u64>,
    pub edges_written: Option<u64>,
}

#[derive(Serialize)]
pub struct ExportReport {
    pub run: RunMetadata,
    pub recorded_at_utc: String,
    pub endpoint: String,
    pub graph_id: String,
    pub scale: String,
    pub export_id: String,
    pub format: String,
    /// `s3://<bucket>/<prefix>`, with anything shaped like an AWS account id
    /// or access key removed. The role ARN is never recorded.
    pub destination_prefix: String,
    /// `done`, `failed`, `cancelled`, or `timedOut` when this client stopped waiting.
    pub status: String,
    pub failure_reason: Option<String>,
    /// From `CreateExport` to first seeing the export ended, as this client
    /// saw it: it includes up to one poll interval after the export ended.
    pub wall_seconds: f64,
    pub poll_seconds: u64,
    /// From the export's `createdAt` to its last state change, by the service's clock.
    pub server_seconds: Option<f64>,
    /// Bytes written to the destination, parts and manifest together.
    pub exported_bytes: Option<u64>,
    /// The API reports no file count; see `files_written_note`.
    pub files_written: Option<u64>,
    pub files_written_note: &'static str,
    /// The manifest's key, relative to the destination prefix. It is written last.
    pub manifest_key: Option<String>,
    pub exported_nodes: Option<u64>,
    pub exported_edges: Option<u64>,
    /// The one graph generation every exported file was read from.
    pub generation: Option<u64>,
    pub throughput_mb_per_sec: Option<f64>,
    pub graph_node_count: Option<u64>,
    pub graph_edge_count: Option<u64>,
    /// Whether the export wrote as many nodes and edges as the graph reports.
    pub counts_match_graph: Option<bool>,
    /// The stored snapshot the export read: the graph's data plus its indexes.
    /// An export is billed on these bytes, not on the bytes it wrote.
    pub billed_stored_bytes: Option<u64>,
    /// What this export cost a customer, at list price.
    pub estimated_customer_export_usd: Option<f64>,
    pub rate_card: RateCard,
    pub status_transitions: Vec<ExportTransition>,
}

pub const FILES_WRITTEN_NOTE: &str = "not reported by the export API in this version: \
     count the parts listed in the manifest at manifest_key";

fn is_access_key_char(c: char) -> bool {
    c.is_ascii_uppercase() || c.is_ascii_digit()
}

/// Remove what looks like an AWS account id (a run of exactly 12 digits) or an
/// access key id from text bound for a public report.
pub fn redact_aws_identifiers(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;
    while i < chars.len() {
        // Access key ids: AKIA or ASIA followed by 16 upper-case letters or digits.
        let rest: String = chars[i..].iter().take(4).collect();
        if (rest == "AKIA" || rest == "ASIA")
            && chars[i..]
                .iter()
                .take_while(|c| is_access_key_char(**c))
                .count()
                >= 20
        {
            let run = chars[i..]
                .iter()
                .take_while(|c| is_access_key_char(**c))
                .count();
            out.push_str("<redacted-key-id>");
            i += run;
            continue;
        }
        if chars[i].is_ascii_digit() {
            let run = chars[i..].iter().take_while(|c| c.is_ascii_digit()).count();
            if run == 12 {
                out.push_str("<redacted-account-id>");
            } else {
                out.extend(&chars[i..i + run]);
            }
            i += run;
            continue;
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

/// The destination as a report records it.
pub fn destination_for_report(bucket: &str, prefix: Option<&str>) -> String {
    let prefix = prefix.unwrap_or_default().trim_matches('/');
    let raw = if prefix.is_empty() {
        format!("s3://{bucket}/")
    } else {
        format!("s3://{bucket}/{prefix}/")
    };
    redact_aws_identifiers(&raw)
}

/// The bytes an export is billed on, and its list price.
pub fn export_charge(size_bytes: Option<u64>, index_bytes: Option<u64>) -> Option<(u64, f64)> {
    let stored = size_bytes? + index_bytes.unwrap_or(0);
    Some((stored, pricing::export_usd(stored)))
}

pub async fn run_export(conn: &ConnectionConfig, args: ExportArgs) -> Result<()> {
    let client = conn.build_client(true, 4, 60)?;
    let org = conn.organization_id.as_str();
    let graph = args.graph_id.as_str();

    let graph_data = client
        .get_graph(
            GetGraphInput::builder()
                .organization_id(org.to_string())
                .graph_id(graph.to_string())
                .build()?,
        )
        .await
        .map_err(|err| call_failed("get_graph", &err))?
        .graph;
    let size_bytes = graph_data.size_bytes.value().map(|v| (*v).max(0) as u64);
    let index_bytes = graph_data.index_bytes.value().map(|v| (*v).max(0) as u64);
    let graph_node_count = graph_data.node_count.max(0) as u64;
    let graph_edge_count = graph_data.edge_count.max(0) as u64;

    let mut destination = CustomerS3ExportDestination::builder()
        .role_arn(args.s3_role_arn.clone())
        .bucket(args.s3_bucket.clone());
    if let Some(prefix) = &args.s3_prefix {
        destination = destination.prefix(prefix.clone());
    }
    if let Some(region) = &args.s3_region {
        destination = destination.region(region.clone());
    }
    let destination_prefix = destination_for_report(&args.s3_bucket, args.s3_prefix.as_deref());

    let started = Instant::now();
    let created = client
        .create_export(
            CreateExportInput::builder()
                .organization_id(org.to_string())
                .graph_id(graph.to_string())
                .format(ExportFormat::Jsonl)
                .destination(ExportDestination::S3(destination.build()?))
                .build()?,
        )
        .await
        .map_err(|err| call_failed("create_export", &err))?
        .export;
    let export_id = created.id.clone();
    eprintln!("Created export {export_id} to {destination_prefix}");

    if created.status == ExportStatus::PendingStart {
        client
            .start_export(
                StartExportInput::builder()
                    .organization_id(org.to_string())
                    .graph_id(graph.to_string())
                    .export_id(export_id.clone())
                    .build()?,
            )
            .await
            .map_err(|err| call_failed("start_export", &err))?;
    }

    let timeout = Duration::from_secs(args.timeout_seconds);
    let poll = Duration::from_secs(args.poll_seconds.max(1));
    let mut transitions = Vec::new();
    let mut last_status = String::new();
    let (job, timed_out) = loop {
        tokio::time::sleep(poll).await;
        let job = client
            .get_export(
                GetExportInput::builder()
                    .organization_id(org.to_string())
                    .graph_id(graph.to_string())
                    .export_id(export_id.clone())
                    .build()?,
            )
            .await
            .map_err(|err| call_failed("get_export", &err))?
            .export;
        let elapsed = started.elapsed();
        let progress = job.progress.value();
        let nodes = progress.and_then(|p| p.nodes.value().map(|v| (*v).max(0) as u64));
        let edges = progress.and_then(|p| p.edges.value().map(|v| (*v).max(0) as u64));
        if job.status.as_str() != last_status {
            last_status = job.status.as_str().to_string();
            transitions.push(ExportTransition {
                elapsed_seconds: elapsed.as_secs_f64(),
                status: last_status.clone(),
                nodes_written: nodes,
                edges_written: edges,
            });
        }
        eprintln!(
            "  {:6.0}s status={} nodes={} edges={}",
            elapsed.as_secs_f64(),
            job.status.as_str(),
            shown(nodes),
            shown(edges)
        );
        let ended = matches!(
            job.status,
            ExportStatus::Done | ExportStatus::Failed | ExportStatus::Cancelled
        );
        if ended || elapsed >= timeout {
            break (job, !ended);
        }
    };
    let wall_seconds = started.elapsed().as_secs_f64();

    let done = job.status == ExportStatus::Done;
    let result = job.result.value().filter(|_| done);
    let exported_bytes = result.map(|r| r.bytes_written.max(0) as u64);
    let exported_nodes = result.map(|r| r.nodes.max(0) as u64);
    let exported_edges = result.map(|r| r.edges.max(0) as u64);
    let server_seconds = (!timed_out).then(|| seconds_between(job.created_at, job.updated_at));
    // Throughput over the service's own duration when there is one.
    let throughput_mb_per_sec = exported_bytes.map(|bytes| {
        bytes as f64
            / 1e6
            / server_seconds
                .filter(|s| *s > 0.0)
                .unwrap_or(wall_seconds)
                .max(0.001)
    });
    // Only an export that finished is billed here: one that failed is billed
    // by its cause, which this tool cannot see.
    let charge = export_charge(size_bytes, index_bytes).filter(|_| done);

    let run = RunMetadata::new(conn.probe_http_protocol().await);
    let status = if timed_out {
        "timedOut".to_string()
    } else {
        job.status.as_str().to_string()
    };
    let report = ExportReport {
        recorded_at_utc: run.recorded_at_utc.clone(),
        run,
        endpoint: conn.endpoint.clone(),
        graph_id: args.graph_id.clone(),
        scale: args.scale,
        export_id,
        format: job.format.as_str().to_string(),
        destination_prefix,
        status: status.clone(),
        failure_reason: job.failure_reason.value().map(|r| r.as_str().to_string()),
        wall_seconds,
        poll_seconds: poll.as_secs(),
        server_seconds,
        exported_bytes,
        files_written: None,
        files_written_note: FILES_WRITTEN_NOTE,
        manifest_key: result.map(|r| r.manifest_key.clone()),
        exported_nodes,
        exported_edges,
        generation: result.map(|r| r.generation.max(0) as u64),
        throughput_mb_per_sec,
        graph_node_count: Some(graph_node_count),
        graph_edge_count: Some(graph_edge_count),
        counts_match_graph: exported_nodes
            .zip(exported_edges)
            .map(|(nodes, edges)| nodes == graph_node_count && edges == graph_edge_count),
        billed_stored_bytes: charge.map(|(bytes, _)| bytes),
        estimated_customer_export_usd: charge.map(|(_, usd)| usd),
        rate_card: RateCard::published(),
        status_transitions: transitions,
    };

    let json = serde_json::to_string_pretty(&report)?;
    if let Some(out_path) = &args.out {
        write_json_file(out_path, &json)?;
        eprintln!("Saved export report to {}", out_path.display());
    }
    println!("{json}");

    if !done {
        bail!("export ended with status {status}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_export_is_billed_on_the_stored_snapshot_it_read() {
        // 400 GB of data and 65 GB of indexes: 465 GB at $0.02 a GB.
        let (bytes, usd) = export_charge(Some(400_000_000_000), Some(65_000_000_000)).unwrap();
        assert_eq!(bytes, 465_000_000_000);
        assert!((usd - 9.30).abs() < 1e-9, "{usd}");
        // No index bytes reported: the data alone.
        let (bytes, usd) = export_charge(Some(1_000_000_000), None).unwrap();
        assert_eq!(bytes, 1_000_000_000);
        assert!((usd - 0.02).abs() < 1e-12);
        // The graph's size is not measured yet: no estimate, rather than a free export.
        assert_eq!(export_charge(None, Some(5)), None);
    }

    #[test]
    fn destinations_keep_no_account_id_or_key() {
        assert_eq!(
            destination_for_report("bench-exports", Some("/sf1/run-1/")),
            "s3://bench-exports/sf1/run-1/"
        );
        assert_eq!(
            destination_for_report("bench-exports", None),
            "s3://bench-exports/"
        );
        // A bucket named after its account: the twelve digits are fake.
        assert_eq!(
            destination_for_report("exports-000011112222-us-east-1", Some("sf10")),
            "s3://exports-<redacted-account-id>-us-east-1/sf10/"
        );
        // Shorter and longer digit runs are not account ids: dates and timestamps stay.
        assert_eq!(
            redact_aws_identifiers("run-20261205/1764892800123"),
            "run-20261205/1764892800123"
        );
        // Built here so that no key-shaped literal sits in this file.
        let key_shaped = format!("k/AKIA{}/x", "A".repeat(16));
        assert_eq!(redact_aws_identifiers(&key_shaped), "k/<redacted-key-id>/x");
        assert_eq!(
            redact_aws_identifiers("ASIA-pacific/AKIA"),
            "ASIA-pacific/AKIA"
        );
    }

    #[test]
    fn the_report_serializes_times_bytes_and_cost_without_the_role() {
        let (billed, usd) = export_charge(Some(400_000_000), Some(100_000_000)).unwrap();
        let report = ExportReport {
            run: RunMetadata::offline(),
            recorded_at_utc: "2026-01-01T00:00:00Z".to_string(),
            endpoint: "https://api.example.test".to_string(),
            graph_id: "g-1".to_string(),
            scale: "sf1".to_string(),
            export_id: "e-1".to_string(),
            format: "jsonl".to_string(),
            destination_prefix: destination_for_report("exports-000011112222", Some("sf1/run-1")),
            status: "done".to_string(),
            failure_reason: None,
            wall_seconds: 65.0,
            poll_seconds: 5,
            server_seconds: Some(61.5),
            exported_bytes: Some(1_230_000_000),
            files_written: None,
            files_written_note: FILES_WRITTEN_NOTE,
            manifest_key: Some("manifest.json".to_string()),
            exported_nodes: Some(3_181_724),
            exported_edges: Some(17_256_038),
            generation: Some(7),
            throughput_mb_per_sec: Some(20.0),
            graph_node_count: Some(3_181_724),
            graph_edge_count: Some(17_256_038),
            counts_match_graph: Some(true),
            billed_stored_bytes: Some(billed),
            estimated_customer_export_usd: Some(usd),
            rate_card: RateCard::published(),
            status_transitions: vec![ExportTransition {
                elapsed_seconds: 5.0,
                status: "running".to_string(),
                nodes_written: Some(10),
                edges_written: None,
            }],
        };
        let json = serde_json::to_value(&report).unwrap();
        for field in [
            "run",
            "graph_id",
            "scale",
            "destination_prefix",
            "status",
            "wall_seconds",
            "server_seconds",
            "exported_bytes",
            "files_written",
            "estimated_customer_export_usd",
        ] {
            assert!(json.get(field).is_some(), "missing {field}");
        }
        assert_eq!(json["exported_bytes"], 1_230_000_000u64);
        assert_eq!(json["billed_stored_bytes"], 500_000_000u64);
        // $0.02 a GB of the 0.5 GB stored, not of the 1.23 GB written.
        assert_eq!(json["estimated_customer_export_usd"], 0.01);
        assert_eq!(json["rate_card"]["export_usd_per_gb"], 0.02);
        assert_eq!(json["files_written"], serde_json::Value::Null);
        assert_eq!(json["run"]["cli_version"], env!("CARGO_PKG_VERSION"));

        let text = json.to_string();
        assert!(!text.contains("000011112222"));
        assert!(!text.contains("arn:aws"));
        assert!(!text.to_ascii_lowercase().contains("role"));
    }
}
