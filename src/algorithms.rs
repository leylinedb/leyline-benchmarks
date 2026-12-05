use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use chrono::{SecondsFormat, Utc};
use clap::Args;
use leylinedb::{
    EstimateQueryInput, ExecuteQueryInput, GetGraphInput, GraphReadView, LeylineClient,
    QueryJobResult, ResultRow, ResultValue,
};
use serde::Serialize;

use crate::client::{ConnectionConfig, ErrorDetail, call_failed, describe_error};
use crate::import::write_json_file;
use crate::jobs::{JobOutcome, cypher_float, first_job_rows, run_query_job};
use crate::meta::RunMetadata;
use crate::pricing::RateCard;
use crate::queries::SampledKeys;
use crate::stats::shown;

/// All built-in graph algorithm workloads supported by this benchmark CLI.
pub const ALL_ALGORITHMS: &[&str] = &[
    "pagerank",
    "ppr",
    "wcc",
    "cdlp",
    "louvain",
    "bfs",
    "sssp",
    "lcc",
    "triangle_count",
    "scc",
    "kcore",
];

#[derive(Args, Debug)]
pub struct AlgorithmsArgs {
    /// Graph ID to run algorithms against.
    #[arg(long)]
    pub graph_id: String,

    /// Scale label (e.g., sf1, sf10, sf100, sf300, sf1000).
    #[arg(long)]
    pub scale: String,

    /// Comma-separated list of algorithms to run:
    /// pagerank, ppr, wcc, cdlp, louvain, bfs, sssp, lcc, triangle_count, scc, kcore.
    #[arg(long, value_delimiter = ',', default_values_t = vec!["pagerank".to_string(), "wcc".to_string(), "cdlp".to_string(), "bfs".to_string()])]
    pub algos: Vec<String>,

    /// Run every built-in algorithm (all 11 workloads across all 10 algorithm families).
    #[arg(long)]
    pub all_algos: bool,

    /// Also run the local clustering coefficient (`lcc`).
    #[arg(long)]
    pub include_lcc: bool,

    /// The source node key for BFS, SSSP, and Personalized PageRank (`ppr`).
    #[arg(long, alias = "source")]
    pub bfs_source: Option<String>,

    /// Sampled keys JSON from `sample`: BFS, SSSP, and PPR start from its first Person key.
    /// With neither this nor --bfs-source, one Person key is read from the graph.
    #[arg(long)]
    pub keys: Option<PathBuf>,

    /// Rounds for PageRank, Personalized PageRank, and CDLP.
    #[arg(long, default_value_t = 10)]
    pub iterations: u64,

    /// PageRank and Personalized PageRank damping factor.
    #[arg(long, default_value_t = 0.85)]
    pub damping: f64,

    /// PageRank stops early once a round changes the ranks by less than this
    /// in total. The default, 0, runs every round, so two runs do equal work.
    #[arg(long, default_value_t = 0.0)]
    pub tolerance: f64,

    /// Edge weight property name for SSSP.
    #[arg(long, default_value = "weight")]
    pub sssp_weight_property: String,

    /// Fallback weight used by SSSP when an edge lacks `--sssp-weight-property`.
    #[arg(long, default_value_t = 1.0)]
    pub sssp_default_weight: f64,

    /// Run over one relationship type only (e.g. `knows`) instead of every edge.
    #[arg(long)]
    pub edge_type: Option<String>,

    /// Treat every edge as undirected where supported. Sent to each algorithm
    /// except `scc`, which is defined over directed edges.
    #[arg(long)]
    pub undirected: bool,

    /// A WCC over every edge type should leave an LDBC SNB graph in very few
    /// components. Above this share of components to nodes the run fails: it
    /// means edges are missing from the import.
    #[arg(long, default_value_t = 0.05)]
    pub max_component_ratio: f64,

    /// Poll interval in seconds while waiting for each job.
    #[arg(long, default_value_t = 5)]
    pub poll_seconds: u64,

    /// Seconds to wait for each job before giving up on it.
    #[arg(long, default_value_t = 86_400)]
    pub timeout_seconds: u64,

    /// Output JSON path.
    #[arg(long)]
    pub out: Option<PathBuf>,
}

/// The options every algorithm statement states explicitly.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct AlgorithmOptions {
    pub iterations: u64,
    pub damping: f64,
    pub tolerance: f64,
    pub edge_type: Option<String>,
    pub undirected: bool,
    /// The source node key for BFS, SSSP, and Personalized PageRank (`ppr`).
    pub bfs_source: Option<String>,
    /// Edge weight property name for SSSP.
    pub sssp_weight_property: String,
    /// Fallback weight used by SSSP when an edge lacks `sssp_weight_property`.
    pub sssp_default_weight: Option<f64>,
}

/// Every level BFS can assign is below this; a node it did not reach holds a larger value.
pub const BFS_LEVEL_LIMIT: u64 = u32::MAX as u64;

/// Unreachable nodes in SSSP store `f64::MAX`; any reachable path on SNB is far below this bound.
pub const SSSP_DISTANCE_LIMIT: f64 = 1_000_000_000_000.0;

fn is_valid_identifier(value: &str) -> bool {
    let mut chars = value.chars();
    let starts_well = chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_');
    starts_well && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl AlgorithmOptions {
    fn validate(&self) -> Result<()> {
        if self.iterations == 0 {
            bail!("--iterations must be at least 1");
        }
        if !(0.0..1.0).contains(&self.damping) {
            bail!("--damping must be at least 0 and below 1");
        }
        if !(0.0..1.0).contains(&self.tolerance) {
            bail!("--tolerance must be at least 0 and below 1");
        }
        if let Some(edge_type) = &self.edge_type
            && !is_valid_identifier(edge_type)
        {
            bail!("--edge-type '{edge_type}' is not a relationship type name");
        }
        if !self.sssp_weight_property.is_empty() && !is_valid_identifier(&self.sssp_weight_property)
        {
            bail!(
                "--sssp-weight-property '{}' is not a property name",
                self.sssp_weight_property
            );
        }
        if let Some(weight) = self.sssp_default_weight
            && (!weight.is_finite() || weight < 0.0)
        {
            bail!("--sssp-default-weight must be a finite non-negative float");
        }
        Ok(())
    }
}

/// Did the job's result reach the graph, as far as a query can tell.
#[derive(Clone, Debug, Serialize, PartialEq)]
pub struct WriteBackCheck {
    pub property: String,
    pub value_type: String,
    /// The generation the algorithm read.
    pub computed_from_generation: u64,
    /// The first generation that holds the whole result.
    pub generation: u64,
    /// Nodes the job says it wrote a value to.
    pub nodes_written: u64,
    pub read_back_query: String,
    /// `interactive`, or `query-job` when the interactive count was refused.
    pub read_back_method: Option<String>,
    /// Nodes on which a query finds the property, read at `generation`.
    pub read_back_count: Option<u64>,
    pub read_back_ms: Option<f64>,
    pub read_back_error: Option<ErrorDetail>,
    /// The node count the graph reports. It can trail recent writes.
    pub graph_node_count: Option<u64>,
    /// For BFS: the node it started from, and how many nodes it reached, the
    /// source included. BFS writes a value to every node, so `nodes_written`
    /// alone does not show that it travelled anywhere.
    pub bfs_source: Option<String>,
    pub bfs_reachable_query: Option<String>,
    pub bfs_reachable_count: Option<u64>,
    /// For SSSP: the source node and how many nodes received a finite distance.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sssp_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sssp_reachable_query: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sssp_reachable_count: Option<u64>,
    /// Components per node, for WCC.
    pub component_ratio: Option<f64>,
    /// Whether the WCC result is as connected as an SNB graph must be.
    /// Absent when the check does not apply (not WCC, or one edge type only).
    pub connected: Option<bool>,
    /// True when every check that applies passed.
    pub verified: bool,
    pub problems: Vec<String>,
}

#[derive(Serialize)]
pub struct AlgorithmRunReport {
    pub algorithm: String,
    pub started_at_utc: String,
    pub ended_at_utc: String,
    pub options: AlgorithmOptions,
    pub job: JobOutcome,
    pub wall_seconds: f64,
    /// `wall_seconds` is measured by polling: it can exceed the job's own
    /// duration by up to this many seconds.
    pub poll_seconds: u64,
    pub estimated_read_units: Option<u64>,
    pub actual_read_units: Option<u64>,
    /// List price of the read units the job metered.
    pub estimated_customer_usd: Option<f64>,
    pub completed_iterations: Option<u64>,
    pub component_count: Option<u64>,
    pub triangle_count: Option<u64>,
    pub write_back: Option<WriteBackCheck>,
}

#[derive(Serialize)]
pub struct AlgorithmsReport {
    pub run: RunMetadata,
    pub recorded_at_utc: String,
    pub endpoint: String,
    pub graph_id: String,
    pub scale: String,
    pub rate_card: RateCard,
    pub runs: Vec<AlgorithmRunReport>,
}

fn escape_cypher_string(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\'', "\\'")
}

/// The statement for one algorithm, with every option that changes the amount
/// of work written out instead of left to a server default.
pub fn algorithm_query(name: &str, property: &str, opts: &AlgorithmOptions) -> Result<String> {
    opts.validate()?;
    let mut args = vec![format!("writeProperty: '{property}'")];
    let procedure = if name == "ppr" { "pagerank" } else { name };
    match name {
        "pagerank" => {
            args.push(format!("iterations: {}", opts.iterations));
            args.push(format!("damping: {}", cypher_float(opts.damping)));
            args.push(format!("tolerance: {}", cypher_float(opts.tolerance)));
        }
        "ppr" => {
            let source = opts
                .bfs_source
                .as_deref()
                .context("ppr needs a source node key")?;
            args.insert(0, format!("source: '{}'", escape_cypher_string(source)));
            args.push(format!("iterations: {}", opts.iterations));
            args.push(format!("damping: {}", cypher_float(opts.damping)));
            args.push(format!("tolerance: {}", cypher_float(opts.tolerance)));
        }
        "cdlp" => args.push(format!("iterations: {}", opts.iterations)),
        "bfs" => {
            let source = opts
                .bfs_source
                .as_deref()
                .context("bfs needs a source node key")?;
            args.insert(0, format!("source: '{}'", escape_cypher_string(source)));
        }
        "sssp" => {
            let source = opts
                .bfs_source
                .as_deref()
                .context("sssp needs a source node key")?;
            if opts.sssp_weight_property.is_empty() {
                bail!("sssp needs a non-empty --sssp-weight-property");
            }
            args.insert(0, format!("source: '{}'", escape_cypher_string(source)));
            args.push(format!("weightProperty: '{}'", opts.sssp_weight_property));
            if let Some(default_weight) = opts.sssp_default_weight {
                args.push(format!("defaultWeight: {}", cypher_float(default_weight)));
            }
        }
        "wcc" | "lcc" | "triangle_count" | "louvain" | "scc" | "kcore" => {}
        other => {
            bail!(
                "unsupported algorithm '{other}' (supported: {})",
                ALL_ALGORITHMS.join(", ")
            )
        }
    }
    if let Some(edge_type) = &opts.edge_type {
        args.push(format!("edgeType: '{edge_type}'"));
    }
    if opts.undirected && name != "scc" {
        args.push("undirected: true".to_string());
    }
    Ok(format!("CALL {procedure}({{{}}})", args.join(", ")))
}

fn property_prefix(name: &str) -> &'static str {
    match name {
        "pagerank" => "bench_pr",
        "ppr" => "bench_ppr",
        "wcc" => "bench_wcc",
        "cdlp" => "bench_cdlp",
        "louvain" => "bench_louvain",
        "bfs" => "bench_bfs",
        "sssp" => "bench_sssp",
        "lcc" => "bench_lcc",
        "triangle_count" => "bench_tri",
        "scc" => "bench_scc",
        "kcore" => "bench_kcore",
        _ => "bench_algo",
    }
}

pub fn read_back_query(property: &str) -> String {
    format!("MATCH (n) WHERE n.{property} IS NOT NULL RETURN count(n)")
}

/// Counts the nodes BFS gave a level to, which are the ones it reached.
pub fn bfs_reachable_query(property: &str) -> String {
    format!(
        "MATCH (n) WHERE n.{property} >= 0 AND n.{property} < {BFS_LEVEL_LIMIT} RETURN count(n)"
    )
}

/// Counts the nodes SSSP gave a finite distance to, which are the ones it reached.
pub fn sssp_reachable_query(property: &str) -> String {
    format!(
        "MATCH (n) WHERE n.{property} >= 0.0 AND n.{property} < {} RETURN count(n)",
        cypher_float(SSSP_DISTANCE_LIMIT)
    )
}

/// What is wrong with a BFS result, if anything.
pub fn bfs_problems(reachable: Option<u64>) -> Vec<String> {
    reachability_problems("BFS", reachable)
}

/// What is wrong with an SSSP result, if anything.
pub fn sssp_problems(reachable: Option<u64>) -> Vec<String> {
    reachability_problems("SSSP", reachable)
}

fn reachability_problems(label: &str, reachable: Option<u64>) -> Vec<String> {
    match reachable {
        None => vec![format!(
            "the number of nodes {label} reached could not be read"
        )],
        Some(0) => vec![format!("{label} reached no node, not even its source")],
        Some(1) => vec![format!(
            "{label} reached only its source: no edge leaves it in the direction searched"
        )],
        Some(_) => Vec::new(),
    }
}

/// What is wrong with a write-back, if anything. A job that reports success
/// proves nothing about the graph: the property has to be there when read.
pub fn write_back_problems(nodes_written: u64, read_back_count: Option<u64>) -> Vec<String> {
    let mut problems = Vec::new();
    if nodes_written == 0 {
        problems.push("the job succeeded but wrote the property to no node".to_string());
    }
    match read_back_count {
        None => problems.push("the property could not be read back".to_string()),
        Some(found) if found != nodes_written => problems.push(format!(
            "the job reports {nodes_written} nodes written, a query finds the property on {found}"
        )),
        Some(_) => {}
    }
    problems
}

/// Components per node, and whether that is few enough for a connected graph.
pub fn component_check(
    component_count: Option<u64>,
    nodes: u64,
    max_ratio: f64,
) -> Option<(f64, bool)> {
    let components = component_count?;
    if nodes == 0 {
        return None;
    }
    let ratio = components as f64 / nodes as f64;
    Some((ratio, ratio <= max_ratio))
}

/// What the connectivity check of a whole-graph WCC run found wrong, if
/// anything. A check that could not run is a problem too: a run nobody checked
/// is not a verified run.
pub fn connectivity_problem(
    component_count: Option<u64>,
    nodes: u64,
    max_ratio: f64,
) -> Option<String> {
    match (
        component_check(component_count, nodes, max_ratio),
        component_count,
    ) {
        (Some((_, true)), _) => None,
        (Some((_, false)), _) => Some(format!(
            "{} components over {nodes} nodes: the graph is not connected, edges are missing",
            component_count.unwrap_or(0)
        )),
        (None, None) => Some(
            "the job reported no component count, so the connectivity check could not run"
                .to_string(),
        ),
        // No node was written: `write_back_problems` already says so.
        (None, Some(_)) => None,
    }
}

/// Why one run makes the command fail, if it does. `job` is `Err` with the
/// status of a job that did not succeed; `write_back` is whether the result
/// was verified, and what was wrong with it.
///
/// A job that did not succeed is reported as that, whatever else is known. A
/// job that succeeded with no node-property result left nothing to verify,
/// which is a failure too: only a verified write-back passes.
pub fn run_failure(
    algorithm: &str,
    job: Result<(), &str>,
    write_back: Option<(bool, &[String])>,
) -> Option<String> {
    match (job, write_back) {
        (Err(status), _) => Some(format!("{algorithm} ended {status}")),
        (Ok(()), None) => Some(format!("{algorithm} returned no node property")),
        (Ok(()), Some((false, problems))) => Some(format!("{algorithm}: {}", problems.join("; "))),
        (Ok(()), Some((true, _))) => None,
    }
}

/// What a run says about the connectivity of the graph.
#[derive(Debug, PartialEq)]
pub struct Connectivity {
    /// Components per node, for any WCC run that reported a count.
    pub component_ratio: Option<f64>,
    /// The verdict, for a WCC over every edge type only.
    pub connected: Option<bool>,
    /// What makes the run unverified, if anything.
    pub problem: Option<String>,
}

/// Judge connectivity from one run. Only a WCC over every edge type is judged:
/// the check is about the whole graph, and with `--edge-type` every node that
/// type does not touch is its own component, which says nothing about missing
/// edges. The verdict and the problem come from this one place, so they agree.
pub fn connectivity_of(
    algo: &str,
    edge_type: Option<&str>,
    component_count: Option<u64>,
    nodes_written: u64,
    max_ratio: f64,
) -> Connectivity {
    if algo != "wcc" {
        return Connectivity {
            component_ratio: None,
            connected: None,
            problem: None,
        };
    }
    let check = component_check(component_count, nodes_written, max_ratio);
    let judged = edge_type.is_none();
    Connectivity {
        component_ratio: check.map(|(ratio, _)| ratio),
        connected: check.filter(|_| judged).map(|(_, ok)| ok),
        problem: judged
            .then(|| connectivity_problem(component_count, nodes_written, max_ratio))
            .flatten(),
    }
}

fn first_count(rows: &[ResultRow]) -> Option<u64> {
    match rows.first()?.first()? {
        Some(ResultValue::Integer(n)) => Some((*n).max(0) as u64),
        _ => None,
    }
}

struct ReadBack {
    method: Option<String>,
    count: Option<u64>,
    ms: Option<f64>,
    error: Option<ErrorDetail>,
}

/// Count the nodes that hold `property`, at the generation the job's result is complete in.
async fn read_back(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    query: &str,
    generation: i64,
    timeout: Duration,
) -> ReadBack {
    let started = Instant::now();
    let elapsed_ms = |started: Instant| Some(started.elapsed().as_secs_f64() * 1000.0);
    let input = ExecuteQueryInput::builder()
        .organization_id(org_id.to_string())
        .graph_id(graph_id.to_string())
        .query(query.to_string())
        .read_view(GraphReadView::AtLeastGeneration(generation))
        .build();
    let interactive_error = match input {
        Ok(input) => match client.execute_query(input).await {
            Ok(out) => {
                return ReadBack {
                    method: Some("interactive".to_string()),
                    count: first_count(&out.rows),
                    ms: elapsed_ms(started),
                    error: None,
                };
            }
            Err(err) => describe_error(&err),
        },
        Err(e) => ErrorDetail {
            label: "invalid_request".to_string(),
            message: Some(e.to_string()),
            ..ErrorDetail::default()
        },
    };

    // A count over every node is too much for an interactive query on a large
    // graph. A query job submitted now reads a generation at or after the result's.
    eprintln!(
        "  interactive read-back was refused ({interactive_error}); counting with a query job..."
    );
    let started = Instant::now();
    let (outcome, _) = run_query_job(
        client,
        org_id,
        graph_id,
        query,
        Duration::from_secs(2),
        timeout,
    )
    .await;
    let (true, Some(job_id)) = (outcome.succeeded(), &outcome.job_id) else {
        return ReadBack {
            method: Some("query-job".to_string()),
            count: None,
            ms: elapsed_ms(started),
            error: outcome.error.or(Some(interactive_error)),
        };
    };
    match first_job_rows(client, org_id, graph_id, job_id).await {
        Ok(rows) => ReadBack {
            method: Some("query-job".to_string()),
            count: first_count(&rows),
            ms: elapsed_ms(started),
            error: None,
        },
        Err(detail) => ReadBack {
            method: Some("query-job".to_string()),
            count: None,
            ms: elapsed_ms(started),
            error: Some(detail),
        },
    }
}

pub async fn run_algorithms(conn: &ConnectionConfig, args: AlgorithmsArgs) -> Result<()> {
    let mut algos = if args.all_algos {
        ALL_ALGORITHMS.iter().map(|s| (*s).to_string()).collect()
    } else {
        args.algos.clone()
    };
    if args.include_lcc && !algos.iter().any(|a| a == "lcc") {
        algos.push("lcc".to_string());
    }
    let client = conn.build_client(true, 8, 60)?;
    let org = conn.organization_id.as_str();
    let graph = args.graph_id.as_str();

    let needs_source = algos
        .iter()
        .any(|a| matches!(a.as_str(), "bfs" | "sssp" | "ppr"));
    let bfs_source = if !needs_source {
        None
    } else if let Some(key) = &args.bfs_source {
        Some(key.clone())
    } else if let Some(path) = &args.keys {
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let keys: SampledKeys = serde_json::from_str(&raw)?;
        Some(
            keys.person_keys
                .first()
                .cloned()
                .with_context(|| format!("{} holds no Person key", path.display()))?,
        )
    } else {
        let out = client
            .execute_query(
                ExecuteQueryInput::builder()
                    .organization_id(org.to_string())
                    .graph_id(graph.to_string())
                    .query("MATCH (p:Person) RETURN p.key LIMIT 1".to_string())
                    .build()?,
            )
            .await
            .map_err(|err| call_failed("reading a Person key for the algorithm source", &err))?;
        match out.rows.first().and_then(|row| row.first()) {
            Some(Some(ResultValue::String(key))) => Some(key.clone()),
            _ => bail!("the graph holds no Person node to start from; pass --source"),
        }
    };

    let opts = AlgorithmOptions {
        iterations: args.iterations,
        damping: args.damping,
        tolerance: args.tolerance,
        edge_type: args.edge_type.clone(),
        undirected: args.undirected,
        bfs_source,
        sssp_weight_property: args.sssp_weight_property.clone(),
        sssp_default_weight: Some(args.sssp_default_weight),
    };
    let run_tag = Utc::now().timestamp().to_string();
    // Refuse a bad algorithm name or option before any job is paid for.
    let mut statements = Vec::with_capacity(algos.len());
    for algo in &algos {
        let property = format!("{}_{run_tag}", property_prefix(algo));
        statements.push((algo.clone(), algorithm_query(algo, &property, &opts)?));
    }
    let mut runs = Vec::with_capacity(statements.len());

    for (algo, query) in statements {
        eprintln!("Estimating {algo}: {query}");
        let estimate = EstimateQueryInput::builder()
            .organization_id(org.to_string())
            .graph_id(graph.to_string())
            .query(query.clone())
            .build()?;
        let est_ru = match client.estimate_query(estimate).await {
            Ok(out) => {
                eprintln!(
                    "  estimated_read_units={} class={}",
                    out.estimated_read_units,
                    out.execution_class.as_str()
                );
                Some(out.estimated_read_units.max(0) as u64)
            }
            Err(err) => {
                eprintln!("  estimate warning: {}", describe_error(&err));
                None
            }
        };

        eprintln!("Running {algo}...");
        let started_at_utc = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let (job, data) = run_query_job(
            &client,
            org,
            graph,
            &query,
            Duration::from_secs(args.poll_seconds.max(1)),
            Duration::from_secs(args.timeout_seconds),
        )
        .await;
        let ended_at_utc = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        let summary = data.as_ref().and_then(|j| j.summary.value());
        let completed_iterations =
            summary.and_then(|s| s.completed_iterations.value().map(|v| (*v).max(0) as u64));
        let component_count =
            summary.and_then(|s| s.component_count.value().map(|v| (*v).max(0) as u64));
        let triangle_count =
            summary.and_then(|s| s.triangle_count.value().map(|v| (*v).max(0) as u64));

        let node_property = match data.as_ref().and_then(|j| j.result.value()) {
            Some(QueryJobResult::NodeProperty(result)) if job.succeeded() => Some(result.clone()),
            _ => None,
        };
        let write_back = match node_property {
            None => None,
            Some(result) => {
                let nodes_written = result.nodes_written.max(0) as u64;
                let read_back_query = read_back_query(&result.property);
                let back = read_back(
                    &client,
                    org,
                    graph,
                    &read_back_query,
                    result.generation,
                    Duration::from_secs(args.timeout_seconds),
                )
                .await;
                let graph_node_count = match GetGraphInput::builder()
                    .organization_id(org.to_string())
                    .graph_id(graph.to_string())
                    .build()
                {
                    Ok(input) => client
                        .get_graph(input)
                        .await
                        .ok()
                        .map(|out| out.graph.node_count.max(0) as u64),
                    Err(_) => None,
                };

                let mut problems = write_back_problems(nodes_written, back.count);
                let (bfs_query, bfs_reachable) = if algo == "bfs" {
                    let query = bfs_reachable_query(&result.property);
                    let reached = read_back(
                        &client,
                        org,
                        graph,
                        &query,
                        result.generation,
                        Duration::from_secs(args.timeout_seconds),
                    )
                    .await;
                    problems.extend(bfs_problems(reached.count));
                    (Some(query), reached.count)
                } else {
                    (None, None)
                };
                let (sssp_query, sssp_reachable) = if algo == "sssp" {
                    let query = sssp_reachable_query(&result.property);
                    let reached = read_back(
                        &client,
                        org,
                        graph,
                        &query,
                        result.generation,
                        Duration::from_secs(args.timeout_seconds),
                    )
                    .await;
                    problems.extend(sssp_problems(reached.count));
                    (Some(query), reached.count)
                } else {
                    (None, None)
                };
                let connectivity = connectivity_of(
                    &algo,
                    opts.edge_type.as_deref(),
                    component_count,
                    nodes_written,
                    args.max_component_ratio,
                );
                problems.extend(connectivity.problem);
                Some(WriteBackCheck {
                    property: result.property.clone(),
                    value_type: result.value_type.as_str().to_string(),
                    computed_from_generation: result.computed_from_generation.max(0) as u64,
                    generation: result.generation.max(0) as u64,
                    nodes_written,
                    read_back_query,
                    read_back_method: back.method,
                    read_back_count: back.count,
                    read_back_ms: back.ms,
                    read_back_error: back.error,
                    graph_node_count,
                    bfs_source: opts.bfs_source.clone().filter(|_| algo == "bfs"),
                    bfs_reachable_query: bfs_query,
                    bfs_reachable_count: bfs_reachable,
                    sssp_source: opts.bfs_source.clone().filter(|_| algo == "sssp"),
                    sssp_reachable_query: sssp_query,
                    sssp_reachable_count: sssp_reachable,
                    component_ratio: connectivity.component_ratio,
                    connected: connectivity.connected,
                    verified: problems.is_empty(),
                    problems,
                })
            }
        };

        let run = AlgorithmRunReport {
            algorithm: algo.clone(),
            started_at_utc,
            ended_at_utc,
            options: opts.clone(),
            wall_seconds: job.wall_ms / 1000.0,
            poll_seconds: args.poll_seconds.max(1),
            estimated_read_units: est_ru.or(job.estimated_read_units),
            actual_read_units: job.read_units,
            estimated_customer_usd: job.estimated_customer_usd,
            completed_iterations,
            component_count,
            triangle_count,
            write_back,
            job,
        };
        eprintln!(
            "Finished {algo}: status={} wall={:.1}s read_units={} usd={}",
            run.job.status,
            run.wall_seconds,
            shown(run.actual_read_units),
            shown(run.estimated_customer_usd.map(|usd| format!("{usd:.4}")))
        );
        match &run.write_back {
            Some(check) => eprintln!(
                "  write-back: nodes_written={} read_back={} ({}) verified={} {}",
                check.nodes_written,
                shown(check.read_back_count),
                check.read_back_method.as_deref().unwrap_or("not read"),
                check.verified,
                check.problems.join("; ")
            ),
            None => eprintln!("  no result to verify"),
        }
        runs.push(run);
    }

    let failures: Vec<String> = runs
        .iter()
        .filter_map(|run| {
            run_failure(
                &run.algorithm,
                run.job
                    .succeeded()
                    .then_some(())
                    .ok_or(run.job.status.as_str()),
                run.write_back
                    .as_ref()
                    .map(|check| (check.verified, check.problems.as_slice())),
            )
        })
        .collect();

    let run = RunMetadata::new(conn.probe_http_protocol().await);
    let report = AlgorithmsReport {
        recorded_at_utc: run.recorded_at_utc.clone(),
        run,
        endpoint: conn.endpoint.clone(),
        graph_id: args.graph_id,
        scale: args.scale,
        rate_card: RateCard::published(),
        runs,
    };

    let json = serde_json::to_string_pretty(&report)?;
    if let Some(out_path) = &args.out {
        write_json_file(out_path, &json)?;
        eprintln!("Saved algorithms report to {}", out_path.display());
    }
    println!("{json}");

    if !failures.is_empty() {
        bail!("algorithm verification failed: {}", failures.join(" | "));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> AlgorithmOptions {
        AlgorithmOptions {
            iterations: 10,
            damping: 0.85,
            tolerance: 0.0,
            edge_type: None,
            undirected: false,
            bfs_source: None,
            sssp_weight_property: "weight".to_string(),
            sssp_default_weight: Some(1.0),
        }
    }

    #[test]
    fn bfs_names_its_source_and_lcc_takes_no_rounds() {
        let from = AlgorithmOptions {
            bfs_source: Some("Person:933".to_string()),
            ..opts()
        };
        assert_eq!(
            algorithm_query("bfs", "bench_bfs_1", &from).unwrap(),
            "CALL bfs({source: 'Person:933', writeProperty: 'bench_bfs_1'})"
        );
        let quoted = AlgorithmOptions {
            bfs_source: Some("O'Brien".to_string()),
            undirected: true,
            ..opts()
        };
        assert_eq!(
            algorithm_query("bfs", "b", &quoted).unwrap(),
            "CALL bfs({source: 'O\\'Brien', writeProperty: 'b', undirected: true})"
        );
        // No source: refused here, before a job is submitted.
        assert!(algorithm_query("bfs", "b", &opts()).is_err());
        assert_eq!(
            algorithm_query("lcc", "bench_lcc_1", &from).unwrap(),
            "CALL lcc({writeProperty: 'bench_lcc_1'})"
        );
        assert_eq!(property_prefix("bfs"), "bench_bfs");
        assert_eq!(property_prefix("lcc"), "bench_lcc");
    }

    #[test]
    fn bfs_must_reach_more_than_its_source() {
        assert_eq!(
            bfs_reachable_query("bench_bfs_1"),
            "MATCH (n) WHERE n.bench_bfs_1 >= 0 AND n.bench_bfs_1 < 4294967295 RETURN count(n)"
        );
        assert!(bfs_problems(Some(3_181_724)).is_empty());
        assert!(bfs_problems(Some(2)).is_empty());
        // Every node holds a value after BFS, reached or not: a count of one
        // means the search never left the source.
        assert!(bfs_problems(Some(1))[0].contains("only its source"));
        assert!(bfs_problems(Some(0))[0].contains("no node"));
        assert!(bfs_problems(None)[0].contains("could not be read"));
    }

    #[test]
    fn pagerank_states_damping_and_a_tolerance_that_runs_every_round() {
        assert_eq!(
            algorithm_query("pagerank", "bench_pr_1", &opts()).unwrap(),
            "CALL pagerank({writeProperty: 'bench_pr_1', iterations: 10, damping: 0.85, tolerance: 0.0})"
        );
        // The server default tolerance, 1e-4, stops early: stating it changes the work done.
        let early = AlgorithmOptions {
            tolerance: 0.0001,
            iterations: 20,
            ..opts()
        };
        assert_eq!(
            algorithm_query("pagerank", "p", &early).unwrap(),
            "CALL pagerank({writeProperty: 'p', iterations: 20, damping: 0.85, tolerance: 0.0001})"
        );
    }

    #[test]
    fn edge_type_and_direction_are_optional() {
        let knows = AlgorithmOptions {
            edge_type: Some("knows".to_string()),
            undirected: true,
            ..opts()
        };
        assert_eq!(
            algorithm_query("pagerank", "p", &knows).unwrap(),
            "CALL pagerank({writeProperty: 'p', iterations: 10, damping: 0.85, tolerance: 0.0, edgeType: 'knows', undirected: true})"
        );
        assert_eq!(
            algorithm_query("wcc", "w", &knows).unwrap(),
            "CALL wcc({writeProperty: 'w', edgeType: 'knows', undirected: true})"
        );
        assert_eq!(
            algorithm_query("wcc", "w", &opts()).unwrap(),
            "CALL wcc({writeProperty: 'w'})"
        );
        assert_eq!(
            algorithm_query("cdlp", "c", &opts()).unwrap(),
            "CALL cdlp({writeProperty: 'c', iterations: 10})"
        );
    }

    #[test]
    fn all_ten_algorithm_families_emit_valid_statements() {
        let from = AlgorithmOptions {
            bfs_source: Some("Person:933".to_string()),
            ..opts()
        };
        assert_eq!(
            algorithm_query("ppr", "bench_ppr_1", &from).unwrap(),
            "CALL pagerank({source: 'Person:933', writeProperty: 'bench_ppr_1', iterations: 10, damping: 0.85, tolerance: 0.0})"
        );
        assert_eq!(
            algorithm_query("louvain", "bench_louvain_1", &from).unwrap(),
            "CALL louvain({writeProperty: 'bench_louvain_1'})"
        );
        assert_eq!(
            algorithm_query("sssp", "bench_sssp_1", &from).unwrap(),
            "CALL sssp({source: 'Person:933', writeProperty: 'bench_sssp_1', weightProperty: 'weight', defaultWeight: 1.0})"
        );
        assert_eq!(
            algorithm_query("triangle_count", "bench_tri_1", &from).unwrap(),
            "CALL triangle_count({writeProperty: 'bench_tri_1'})"
        );
        assert_eq!(
            algorithm_query("scc", "bench_scc_1", &from).unwrap(),
            "CALL scc({writeProperty: 'bench_scc_1'})"
        );
        assert_eq!(
            algorithm_query("kcore", "bench_kcore_1", &from).unwrap(),
            "CALL kcore({writeProperty: 'bench_kcore_1'})"
        );
        // SCC is directed by definition and omits `undirected: true` even when --undirected is set.
        let undirected = AlgorithmOptions {
            undirected: true,
            ..from.clone()
        };
        assert_eq!(
            algorithm_query("scc", "bench_scc_1", &undirected).unwrap(),
            "CALL scc({writeProperty: 'bench_scc_1'})"
        );
        assert_eq!(
            algorithm_query("kcore", "bench_kcore_1", &undirected).unwrap(),
            "CALL kcore({writeProperty: 'bench_kcore_1', undirected: true})"
        );
        // Source-dependent algorithms fail before dispatch if no source is provided.
        assert!(algorithm_query("ppr", "p", &opts()).is_err());
        assert!(algorithm_query("sssp", "s", &opts()).is_err());
        // SSSP reachability check checks finite non-negative distances.
        assert_eq!(
            sssp_reachable_query("bench_sssp_1"),
            "MATCH (n) WHERE n.bench_sssp_1 >= 0.0 AND n.bench_sssp_1 < 1000000000000.0 RETURN count(n)"
        );
        assert!(sssp_problems(Some(500)).is_empty());
        assert!(sssp_problems(Some(1))[0].contains("SSSP reached only its source"));
        assert_eq!(property_prefix("ppr"), "bench_ppr");
        assert_eq!(property_prefix("louvain"), "bench_louvain");
        assert_eq!(property_prefix("sssp"), "bench_sssp");
        assert_eq!(property_prefix("triangle_count"), "bench_tri");
        assert_eq!(property_prefix("scc"), "bench_scc");
        assert_eq!(property_prefix("kcore"), "bench_kcore");
    }

    #[test]
    fn bad_options_are_refused_before_a_job_is_submitted() {
        assert!(algorithm_query("betweenness", "p", &opts()).is_err());
        for bad in [
            AlgorithmOptions {
                iterations: 0,
                ..opts()
            },
            AlgorithmOptions {
                damping: 1.0,
                ..opts()
            },
            AlgorithmOptions {
                damping: -0.1,
                ..opts()
            },
            AlgorithmOptions {
                tolerance: 1.0,
                ..opts()
            },
            AlgorithmOptions {
                tolerance: f64::NAN,
                ..opts()
            },
            AlgorithmOptions {
                edge_type: Some("knows'}) //".to_string()),
                ..opts()
            },
            AlgorithmOptions {
                edge_type: Some(String::new()),
                ..opts()
            },
            AlgorithmOptions {
                sssp_weight_property: "weight'}) //".to_string(),
                ..opts()
            },
            AlgorithmOptions {
                sssp_default_weight: Some(-1.0),
                ..opts()
            },
            AlgorithmOptions {
                sssp_default_weight: Some(f64::INFINITY),
                ..opts()
            },
        ] {
            assert!(algorithm_query("pagerank", "p", &bad).is_err(), "{bad:?}");
        }
        let no_weight_prop = AlgorithmOptions {
            bfs_source: Some("Person:933".to_string()),
            sssp_weight_property: String::new(),
            ..opts()
        };
        assert!(algorithm_query("sssp", "s", &no_weight_prop).is_err());
    }

    #[test]
    fn a_job_that_wrote_nothing_is_not_verified() {
        assert!(write_back_problems(3_181_724, Some(3_181_724)).is_empty());
        // Succeeded, zero nodes: a job status alone would call this a pass.
        let empty = write_back_problems(0, Some(0));
        assert_eq!(empty.len(), 1);
        assert!(empty[0].contains("no node"));
        // The job's own count disagrees with what a query finds.
        let short = write_back_problems(100, Some(60));
        assert!(short[0].contains("finds the property on 60"));
        // The read-back did not run: unverified, not passed.
        assert!(write_back_problems(100, None)[0].contains("could not be read back"));
        assert_eq!(
            read_back_query("bench_pr_1"),
            "MATCH (n) WHERE n.bench_pr_1 IS NOT NULL RETURN count(n)"
        );
    }

    #[test]
    fn wcc_component_ratio_flags_a_graph_with_missing_edges() {
        // SNB with all 23 edge types: one giant component.
        let (ratio, ok) = component_check(Some(1), 3_181_724, 0.05).unwrap();
        assert!(ratio < 1e-6 && ok);
        // An import that dropped the foreign-key edges: most messages are alone.
        let (ratio, ok) = component_check(Some(2_900_000), 3_181_724, 0.05).unwrap();
        assert!(ratio > 0.9 && !ok);
        assert_eq!(component_check(None, 10, 0.05), None);
        assert_eq!(component_check(Some(1), 0, 0.05), None);
    }

    #[test]
    fn only_a_verified_write_back_lets_a_run_pass() {
        let problems = vec![
            "wrote no node".to_string(),
            "read back 0 of 5 nodes".to_string(),
        ];
        // Verified: the one way to pass.
        assert_eq!(run_failure("pagerank", Ok(()), Some((true, &[]))), None);
        // Succeeded, and the result is not in the graph.
        assert_eq!(
            run_failure("pagerank", Ok(()), Some((false, &problems))).unwrap(),
            "pagerank: wrote no node; read back 0 of 5 nodes"
        );
        // Succeeded with nothing to verify is not a pass.
        assert_eq!(
            run_failure("wcc", Ok(()), None).unwrap(),
            "wcc returned no node property"
        );
        // A job that did not succeed is named as that, with or without a result.
        assert_eq!(
            run_failure("bfs", Err("failed"), None).unwrap(),
            "bfs ended failed"
        );
        assert_eq!(
            run_failure("bfs", Err("timedOut"), Some((true, &[]))).unwrap(),
            "bfs ended timedOut"
        );
        assert_eq!(
            run_failure("bfs", Err("cancelled"), Some((false, &problems))).unwrap(),
            "bfs ended cancelled"
        );
    }

    #[test]
    fn only_a_wcc_over_every_edge_type_is_judged_for_connectivity() {
        let (split, nodes) = (Some(2_900_000), 3_181_724);
        // Every edge type: most nodes alone means edges are missing.
        let whole = connectivity_of("wcc", None, split, nodes, 0.05);
        assert_eq!(whole.connected, Some(false));
        assert!(whole.component_ratio.unwrap() > 0.9);
        assert!(whole.problem.unwrap().contains("not connected"));
        let joined = connectivity_of("wcc", None, Some(1), nodes, 0.05);
        assert_eq!((joined.connected, joined.problem), (Some(true), None));

        // One edge type: the ratio is reported, and it is no verdict and no problem.
        let knows = connectivity_of("wcc", Some("knows"), split, nodes, 0.05);
        assert!(knows.component_ratio.unwrap() > 0.9);
        assert_eq!((knows.connected, knows.problem), (None, None));
        // Not even a missing count is held against it.
        let knows = connectivity_of("wcc", Some("knows"), None, nodes, 0.05);
        assert_eq!((knows.connected, knows.problem), (None, None));

        // Every edge type and no count: unverified, with no verdict.
        let unchecked = connectivity_of("wcc", None, None, nodes, 0.05);
        assert_eq!(unchecked.connected, None);
        assert!(unchecked.problem.unwrap().contains("could not run"));

        // Other algorithms are never judged, whatever their summary holds.
        for algo in ["pagerank", "cdlp", "bfs", "lcc"] {
            let other = connectivity_of(algo, None, split, nodes, 0.05);
            assert_eq!(
                other,
                Connectivity {
                    component_ratio: None,
                    connected: None,
                    problem: None
                }
            );
        }
    }

    #[test]
    fn a_connectivity_check_that_could_not_run_is_a_problem() {
        assert_eq!(connectivity_problem(Some(1), 3_181_724, 0.05), None);
        let split = connectivity_problem(Some(2_900_000), 3_181_724, 0.05).unwrap();
        assert!(split.contains("2900000 components"), "{split}");
        // The job's summary had no component count: nothing was checked.
        let unchecked = connectivity_problem(None, 3_181_724, 0.05).unwrap();
        assert!(unchecked.contains("could not run"), "{unchecked}");
        // An empty write-back is reported by the write-back check, once.
        assert_eq!(connectivity_problem(Some(1), 0, 0.05), None);
    }

    #[test]
    fn counts_parse_from_the_first_cell() {
        let rows: Vec<ResultRow> = vec![vec![Some(ResultValue::Integer(42))]];
        assert_eq!(first_count(&rows), Some(42));
        assert_eq!(first_count(&[]), None);
        assert_eq!(first_count(&[vec![None]]), None);
    }
}
