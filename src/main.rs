mod algorithms;
mod client;
mod export;
mod homepage;
mod import;
mod jobs;
mod ladder;
mod matrix;
mod meta;
mod pricing;
mod queries;
mod report;
mod sample;
mod snb;
mod stats;

use anyhow::Result;
use clap::{Parser, Subcommand};

use crate::algorithms::AlgorithmsArgs;
use crate::client::{ConnectionConfig, DEFAULT_ENDPOINT, HttpProtocol};
use crate::export::ExportArgs;
use crate::import::{ImportArgs, PrepareArgs};
use crate::ladder::LadderArgs;
use crate::matrix::MatrixArgs;
use crate::report::ReportArgs;
use crate::sample::SampleArgs;

#[derive(Parser, Debug)]
#[command(
    name = "leyline-benchmarks",
    version,
    about = "Reproducible LDBC SNB scale, latency, throughput, and analytics benchmarks for Leyline using the public Rust SDK."
)]
struct Cli {
    /// Leyline API endpoint.
    #[arg(long, env = "LEYLINE_ENDPOINT", default_value = DEFAULT_ENDPOINT, global = true)]
    endpoint: String,

    /// Leyline API key (Bearer token).
    #[arg(
        long,
        env = "LEYLINE_API_KEY",
        default_value = "",
        hide_env_values = true,
        global = true
    )]
    api_key: String,

    /// Leyline organization ID.
    #[arg(
        long,
        env = "LEYLINE_ORGANIZATION_ID",
        default_value = "",
        global = true
    )]
    organization_id: String,

    /// Use HTTP/1.1 only: one request per connection, as the SDK's default client does.
    #[arg(long, global = true, conflicts_with = "http2")]
    http1: bool,

    /// Offer HTTP/2 and multiplex requests over few connections (the default).
    /// Every report records the protocol that was actually negotiated.
    #[arg(long, global = true)]
    http2: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Print the organization's S3 import connector IAM trust & read policies.
    Connector,
    /// Rewrite a merged-fk or raw-mode LDBC SNB dataset as projected CSVs: 8 node and 23 edge types.
    Prepare(PrepareArgs),
    /// Import an LDBC SNB dataset, all 8 node and 23 edge types (upload mode or S3-source mode).
    Import(ImportArgs),
    /// Time an export of a graph to your own S3 bucket.
    Export(ExportArgs),
    /// Sample Person, Tag, hot-hub Tag, and Forum keys from the whole keyspace of an imported graph.
    Sample(SampleArgs),
    /// Run the 24-shape cold/warm latency & EXPLAIN matrix.
    Matrix(MatrixArgs),
    /// Run an open-loop read, sync-write, queued-write, or mixed throughput ladder with durability audit.
    Ladder(LadderArgs),
    /// Run built-in graph algorithms (PageRank, PPR, WCC, CDLP, Louvain, BFS, SSSP, LCC, Triangle Count, SCC, K-Core) and verify what they wrote.
    Algorithms(AlgorithmsArgs),
    /// Merge ladder JSON files of one run into a Markdown summary, or print a homepage row.
    Report(ReportArgs),
}

fn require_conn(cli: &Cli) -> Result<ConnectionConfig> {
    if cli.api_key.is_empty() {
        anyhow::bail!("missing --api-key or LEYLINE_API_KEY");
    }
    if cli.organization_id.is_empty() {
        anyhow::bail!("missing --organization-id or LEYLINE_ORGANIZATION_ID");
    }
    Ok(ConnectionConfig {
        endpoint: cli.endpoint.clone(),
        api_key: cli.api_key.clone(),
        organization_id: cli.organization_id.clone(),
        http_protocol: if cli.http1 {
            HttpProtocol::Http1
        } else {
            HttpProtocol::Http2
        },
    })
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut cli = Cli::parse();
    // The offline commands need no credentials.
    let command = std::mem::replace(&mut cli.command, Command::Connector);
    match command {
        Command::Prepare(args) => tokio::task::block_in_place(|| import::run_prepare(args)),
        Command::Report(args) => report::run_report(args),
        Command::Connector => import::print_connector(&require_conn(&cli)?).await,
        Command::Import(args) => import::run_import(&require_conn(&cli)?, args).await,
        Command::Export(args) => export::run_export(&require_conn(&cli)?, args).await,
        Command::Sample(args) => sample::run_sample(&require_conn(&cli)?, args).await,
        Command::Matrix(args) => matrix::run_matrix(&require_conn(&cli)?, args).await,
        Command::Ladder(args) => ladder::run_ladder(&require_conn(&cli)?, args).await,
        Command::Algorithms(args) => algorithms::run_algorithms(&require_conn(&cli)?, args).await,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn the_command_line_is_well_formed() {
        Cli::command().debug_assert();
    }

    #[test]
    fn http2_is_the_default_and_http1_can_be_forced() {
        let base = [
            "leyline-benchmarks",
            "--api-key",
            "k",
            "--organization-id",
            "o",
        ];
        let parse = |extra: &[&str]| {
            let args: Vec<&str> = base.iter().chain(extra).copied().collect();
            Cli::try_parse_from(args)
        };
        let default = parse(&["connector"]).unwrap();
        assert_eq!(
            require_conn(&default).unwrap().http_protocol,
            HttpProtocol::Http2
        );
        let forced = parse(&["--http1", "connector"]).unwrap();
        assert_eq!(
            require_conn(&forced).unwrap().http_protocol,
            HttpProtocol::Http1
        );
        // The flag is global: it may follow the subcommand.
        let after = parse(&["connector", "--http1"]).unwrap();
        assert_eq!(
            require_conn(&after).unwrap().http_protocol,
            HttpProtocol::Http1
        );
        assert!(parse(&["--http1", "--http2", "connector"]).is_err());
    }

    #[test]
    fn defaults_match_the_documented_methodology() {
        let cli =
            Cli::try_parse_from(["leyline-benchmarks", "matrix", "--keys", "keys.json"]).unwrap();
        let Command::Matrix(args) = cli.command else {
            panic!("not matrix");
        };
        assert_eq!(args.warm_trials, 25);
        assert_eq!(args.key_mode, crate::queries::KeyMode::Rotate);
        assert!(args.fallback_job);
        assert_eq!(args.cold_shape, None);

        let cli =
            Cli::try_parse_from(["leyline-benchmarks", "ladder", "--keys", "keys.json"]).unwrap();
        let Command::Ladder(args) = cli.command else {
            panic!("not ladder");
        };
        assert_eq!(args.arrival, crate::ladder::ArrivalProcess::Poisson);
        assert!((50..=100).contains(&args.poll_interval_ms));

        let cli = Cli::try_parse_from([
            "leyline-benchmarks",
            "algorithms",
            "--graph-id",
            "g",
            "--scale",
            "sf1",
        ])
        .unwrap();
        let Command::Algorithms(args) = cli.command else {
            panic!("not algorithms");
        };
        assert_eq!(
            (args.damping, args.tolerance, args.iterations),
            (0.85, 0.0, 10)
        );
        assert_eq!(args.algos, ["pagerank", "wcc", "cdlp", "bfs"]);
        assert!(!args.include_lcc);
    }

    #[test]
    fn fallback_job_can_be_switched_off() {
        let cli = Cli::try_parse_from([
            "leyline-benchmarks",
            "matrix",
            "--keys",
            "k.json",
            "--fallback-job",
            "false",
            "--cold-shape",
            "point_lookup",
            "--key-mode",
            "hot",
        ])
        .unwrap();
        let Command::Matrix(args) = cli.command else {
            panic!("not matrix");
        };
        assert!(!args.fallback_job);
        assert_eq!(args.cold_shape.as_deref(), Some("point_lookup"));
        assert_eq!(args.key_mode, crate::queries::KeyMode::Hot);
    }

    #[test]
    fn report_takes_ladder_files_or_the_homepage_subcommand() {
        let merge = Cli::try_parse_from([
            "leyline-benchmarks",
            "report",
            "--ladder-files",
            "a.json",
            "b.json",
        ])
        .unwrap();
        let Command::Report(args) = merge.command else {
            panic!("not report");
        };
        assert_eq!(args.ladder_files.len(), 2);
        assert!(args.command.is_none());

        let homepage = Cli::try_parse_from([
            "leyline-benchmarks",
            "report",
            "homepage",
            "--scale",
            "sf100",
            "--dir",
            "results/sf100",
        ])
        .unwrap();
        let Command::Report(args) = homepage.command else {
            panic!("not report");
        };
        let Some(crate::report::ReportCommand::Homepage(row)) = args.command else {
            panic!("not homepage");
        };
        assert_eq!(row.scale, "sf100");
    }
}
