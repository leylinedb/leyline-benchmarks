mod algorithms;
mod client;
mod import;
mod ladder;
mod matrix;
mod queries;
mod report;
mod sample;
mod snb;

use anyhow::Result;
use clap::{Parser, Subcommand};

use crate::algorithms::AlgorithmsArgs;
use crate::client::{ConnectionConfig, DEFAULT_ENDPOINT};
use crate::import::ImportArgs;
use crate::ladder::LadderArgs;
use crate::matrix::MatrixArgs;
use crate::report::ReportArgs;
use crate::sample::SampleArgs;

#[derive(Parser, Debug)]
#[command(
    name = "leyline-benchmarks",
    about = "Reproducible LDBC SNB scale, latency, throughput, and analytics benchmarks for Leyline using the public Rust SDK."
)]
struct Cli {
    /// Leyline API endpoint.
    #[arg(long, env = "LEYLINE_ENDPOINT", default_value = DEFAULT_ENDPOINT, global = true)]
    endpoint: String,

    /// Leyline API key (Bearer token).
    #[arg(long, env = "LEYLINE_API_KEY", default_value = "", global = true)]
    api_key: String,

    /// Leyline organization ID.
    #[arg(
        long,
        env = "LEYLINE_ORGANIZATION_ID",
        default_value = "",
        global = true
    )]
    organization_id: String,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Print the organization's S3 import connector IAM trust & read policies.
    Connector,
    /// Import an LDBC SNB raw CSV dataset (upload mode or S3-source mode).
    Import(ImportArgs),
    /// Sample real Person, Tag, hot-hub Tag, and Forum keys from an imported graph.
    Sample(SampleArgs),
    /// Run the 10-shape cold/warm latency & EXPLAIN matrix.
    Matrix(MatrixArgs),
    /// Run an open-loop read, sync-write, queued-write, or mixed throughput ladder with durability audit.
    Ladder(LadderArgs),
    /// Run built-in graph algorithms (PageRank, WCC, CDLP) on an imported graph.
    Algorithms(AlgorithmsArgs),
    /// Merge one or more ladder JSON files (including multi-worker runs) into a Markdown summary.
    Report(ReportArgs),
}

fn require_conn(endpoint: &str, api_key: &str, organization_id: &str) -> Result<ConnectionConfig> {
    if api_key.is_empty() {
        anyhow::bail!("missing --api-key or LEYLINE_API_KEY");
    }
    if organization_id.is_empty() {
        anyhow::bail!("missing --organization-id or LEYLINE_ORGANIZATION_ID");
    }
    Ok(ConnectionConfig {
        endpoint: endpoint.to_string(),
        api_key: api_key.to_string(),
        organization_id: organization_id.to_string(),
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let endpoint = cli.endpoint;
    let api_key = cli.api_key;
    let organization_id = cli.organization_id;
    match cli.command {
        Command::Connector => {
            import::print_connector(&require_conn(&endpoint, &api_key, &organization_id)?).await
        }
        Command::Import(args) => {
            import::run_import(&require_conn(&endpoint, &api_key, &organization_id)?, args).await
        }
        Command::Sample(args) => {
            sample::run_sample(&require_conn(&endpoint, &api_key, &organization_id)?, args).await
        }
        Command::Matrix(args) => {
            matrix::run_matrix(&require_conn(&endpoint, &api_key, &organization_id)?, args).await
        }
        Command::Ladder(args) => {
            ladder::run_ladder(&require_conn(&endpoint, &api_key, &organization_id)?, args).await
        }
        Command::Algorithms(args) => {
            algorithms::run_algorithms(&require_conn(&endpoint, &api_key, &organization_id)?, args)
                .await
        }
        Command::Report(args) => report::run_report(args),
    }
}
