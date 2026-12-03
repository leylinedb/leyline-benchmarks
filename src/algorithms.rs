use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::Utc;
use clap::Args;
use leylinedb::{CreateQueryJobInput, EstimateQueryInput, GetQueryJobInput, QueryJobStatus};
use serde::Serialize;

use crate::client::ConnectionConfig;
use crate::import::write_json_file;

#[derive(Args, Debug)]
pub struct AlgorithmsArgs {
    /// Graph ID to run algorithms against.
    #[arg(long)]
    pub graph_id: String,

    /// Scale label (e.g., sf1, sf10, sf100, sf300, sf1000).
    #[arg(long)]
    pub scale: String,

    /// Comma-separated list of algorithms to run: pagerank, wcc, cdlp.
    #[arg(long, value_delimiter = ',', default_values_t = vec!["pagerank".to_string(), "wcc".to_string()])]
    pub algos: Vec<String>,

    /// Poll interval in seconds while waiting for each job.
    #[arg(long, default_value_t = 5)]
    pub poll_seconds: u64,

    /// Output JSON path.
    #[arg(long)]
    pub out: Option<PathBuf>,
}

#[derive(Serialize)]
pub struct AlgorithmRunReport {
    pub algorithm: String,
    pub query: String,
    pub job_id: String,
    pub status: String,
    pub failure_reason: Option<String>,
    pub wall_seconds: f64,
    pub estimated_read_units: Option<u64>,
    pub actual_read_units: Option<u64>,
    pub completed_iterations: Option<u64>,
    pub component_count: Option<u64>,
    pub triangle_count: Option<u64>,
}

#[derive(Serialize)]
pub struct AlgorithmsReport {
    pub recorded_at_utc: String,
    pub endpoint: String,
    pub graph_id: String,
    pub scale: String,
    pub runs: Vec<AlgorithmRunReport>,
}

fn algorithm_query(name: &str, run_tag: &str) -> Result<String> {
    match name {
        "pagerank" => Ok(format!(
            "CALL pagerank({{writeProperty: 'bench_pr_{run_tag}', iterations: 10}})"
        )),
        "wcc" => Ok(format!(
            "CALL wcc({{writeProperty: 'bench_wcc_{run_tag}'}})"
        )),
        "cdlp" => Ok(format!(
            "CALL cdlp({{writeProperty: 'bench_cdlp_{run_tag}', iterations: 10}})"
        )),
        other => bail!("unsupported algorithm '{other}' (supported: pagerank, wcc, cdlp)"),
    }
}

pub async fn run_algorithms(conn: &ConnectionConfig, args: AlgorithmsArgs) -> Result<()> {
    let client = conn.build_client(true, 8, 60)?;
    let run_tag = Utc::now().timestamp().to_string();
    let mut runs = Vec::with_capacity(args.algos.len());

    for algo in &args.algos {
        let query = algorithm_query(algo, &run_tag)?;
        eprintln!("Estimating {algo}: {query}");
        let est_ru = match client
            .estimate_query(
                EstimateQueryInput::builder()
                    .organization_id(conn.organization_id.clone())
                    .graph_id(args.graph_id.clone())
                    .query(query.clone())
                    .build()?,
            )
            .await
        {
            Ok(out) => {
                eprintln!(
                    "  estimated_read_units={} class={:?}",
                    out.estimated_read_units, out.execution_class
                );
                Some(out.estimated_read_units as u64)
            }
            Err(e) => {
                eprintln!("  estimate warning: {e}");
                None
            }
        };

        let started = Instant::now();
        let created = client
            .create_query_job(
                CreateQueryJobInput::builder()
                    .organization_id(conn.organization_id.clone())
                    .graph_id(args.graph_id.clone())
                    .query(query.clone())
                    .build()?,
            )
            .await
            .with_context(|| format!("create_query_job failed for {algo}"))?;

        let job_id = created.job.id.clone();
        eprintln!("Started {algo} job {job_id}");

        let final_job = loop {
            tokio::time::sleep(Duration::from_secs(args.poll_seconds)).await;
            let job = client
                .get_query_job(
                    GetQueryJobInput::builder()
                        .organization_id(conn.organization_id.clone())
                        .graph_id(args.graph_id.clone())
                        .job_id(job_id.clone())
                        .build()?,
                )
                .await
                .with_context(|| format!("get_query_job failed for {job_id}"))?
                .job;

            match job.status {
                QueryJobStatus::Succeeded | QueryJobStatus::Failed | QueryJobStatus::Cancelled => {
                    break job;
                }
                _ => {
                    eprintln!(
                        "  {:6.0}s {algo} status={:?}",
                        started.elapsed().as_secs_f64(),
                        job.status
                    );
                }
            }
        };

        let wall_seconds = started.elapsed().as_secs_f64();
        let summary = final_job.summary.value();
        let run = AlgorithmRunReport {
            algorithm: algo.clone(),
            query,
            job_id,
            status: format!("{:?}", final_job.status),
            failure_reason: final_job.failure_reason.value().map(|r| format!("{r:?}")),
            wall_seconds,
            estimated_read_units: est_ru
                .or_else(|| final_job.estimated_read_units.value().map(|v| *v as u64)),
            actual_read_units: final_job.read_units.value().map(|v| *v as u64),
            completed_iterations: summary
                .and_then(|s| s.completed_iterations.value().map(|v| *v as u64)),
            component_count: summary.and_then(|s| s.component_count.value().map(|v| *v as u64)),
            triangle_count: summary.and_then(|s| s.triangle_count.value().map(|v| *v as u64)),
        };

        eprintln!(
            "Finished {algo}: status={} wall={:.1}s ru={:?}",
            run.status, run.wall_seconds, run.actual_read_units
        );
        runs.push(run);
    }

    let report = AlgorithmsReport {
        recorded_at_utc: Utc::now().to_rfc3339(),
        endpoint: conn.endpoint.clone(),
        graph_id: args.graph_id,
        scale: args.scale,
        runs,
    };

    let json = serde_json::to_string_pretty(&report)?;
    if let Some(out_path) = &args.out {
        write_json_file(out_path, &json)?;
        eprintln!("Saved algorithms report to {}", out_path.display());
    }
    println!("{json}");
    Ok(())
}
