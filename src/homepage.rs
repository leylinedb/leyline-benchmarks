//! One row of the benchmark table on the Leyline homepage, from the report
//! files of one scale.
//!
//! Every value comes from a report this CLI wrote. A column whose report is
//! missing, failed, or did not pass its own checks is `--`, never a guess.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::Args;
use serde::Serialize;
use serde_json::Value;

/// What the homepage shows for a value that was not measured.
pub const MISSING: &str = "--";

/// The share of a stage's offered requests that may fail or be dropped for
/// the stage to count as a rate the graph sustained.
pub const MAX_FAILED_SHARE: f64 = 0.01;

#[derive(Args, Debug)]
pub struct HomepageArgs {
    /// Scale label of the row (e.g. sf1, sf100). Reports of other scales in the directory are ignored.
    #[arg(long)]
    pub scale: String,

    /// Directory holding the reports: import*.json, export*.json, ladder*.json,
    /// algorithms*.json and matrix*.json.
    #[arg(long)]
    pub dir: PathBuf,
}

/// The fields of the homepage's `BenchmarkRow`, and three latency fields.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct HomepageRow {
    pub scale: String,
    pub size: String,
    pub nodes: String,
    pub edges: String,
    pub reads_per_sec: String,
    pub writes_per_sec: String,
    pub mixed_per_sec: String,
    pub query_cost: String,
    pub idle_per_month: String,
    pub import_time: String,
    pub import_cost: String,
    pub export_time: String,
    pub export_cost: String,
    pub page_rank: String,
    pub ppr: String,
    pub wcc: String,
    pub communities: String,
    pub louvain: String,
    pub bfs: String,
    pub sssp: String,
    pub lcc: String,
    pub triangle_count: String,
    pub scc: String,
    pub kcore: String,
    pub algo_cost: String,
    pub read_p50_ms: String,
    pub read_p99_ms: String,
    pub cold_start_ms: String,
    pub measured: bool,
}

/// The reports of one scale, as parsed JSON, each with its file name.
#[derive(Clone, Debug, Default)]
pub struct HomepageInputs {
    pub imports: Vec<(String, Value)>,
    pub exports: Vec<(String, Value)>,
    pub ladders: Vec<(String, Value)>,
    pub algorithms: Vec<(String, Value)>,
    pub matrices: Vec<(String, Value)>,
}

// ---------------------------------------------------------------------------
// Formatting
// ---------------------------------------------------------------------------

/// Three significant digits, without trailing zeros: 893, 3.37, 17.3, 10.
fn three_digits(value: f64) -> String {
    let text = if value >= 100.0 {
        format!("{value:.0}")
    } else if value >= 10.0 {
        format!("{value:.1}")
    } else {
        format!("{value:.2}")
    };
    if text.contains('.') {
        text.trim_end_matches('0').trim_end_matches('.').to_string()
    } else {
        text
    }
}

fn with_thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// A node or edge count: `893M`, `3.37B`, `17.3K`.
pub fn fmt_count(n: u64) -> String {
    let v = n as f64;
    if v >= 1e9 {
        format!("{}B", three_digits(v / 1e9))
    } else if v >= 1e6 {
        format!("{}M", three_digits(v / 1e6))
    } else if v >= 1e3 {
        format!("{}K", three_digits(v / 1e3))
    } else {
        n.to_string()
    }
}

/// A size in decimal units: `465 GB`, `1.2 TB`.
pub fn fmt_bytes(bytes: u64) -> String {
    let v = bytes as f64;
    if v >= 1e12 {
        format!("{} TB", three_digits(v / 1e12))
    } else if v >= 1e9 {
        format!("{} GB", three_digits(v / 1e9))
    } else if v >= 1e6 {
        format!("{} MB", three_digits(v / 1e6))
    } else {
        format!("{} KB", three_digits(v / 1e3))
    }
}

/// A request rate rounded to three significant digits: `19,300/s`, `87.4/s`.
pub fn fmt_rate(per_second: f64) -> String {
    if per_second >= 1000.0 {
        let magnitude = 10f64.powi(per_second.log10().floor() as i32 - 2);
        let rounded = (per_second / magnitude).round() * magnitude;
        format!("{}/s", with_thousands(rounded as u64))
    } else {
        format!("{}/s", three_digits(per_second))
    }
}

/// A price: `$9.30`, `$1,234`, and two significant digits below a cent.
pub fn fmt_usd(usd: f64) -> String {
    if usd >= 1000.0 {
        format!("${}", with_thousands(usd.round() as u64))
    } else if usd >= 0.01 || usd <= 0.0 {
        format!("${usd:.2}")
    } else {
        let decimals = (-usd.log10().floor()) as usize + 1;
        format!("${usd:.decimals$}")
    }
}

/// A duration: `0.74 s`, `5.8 s`, `42 s`, `14 min`, `2.3 h`.
pub fn fmt_duration(seconds: f64) -> String {
    if seconds < 10.0 {
        format!("{} s", three_digits((seconds * 100.0).round() / 100.0))
    } else if seconds < 90.0 {
        format!("{seconds:.0} s")
    } else if seconds < 600.0 {
        format!("{} min", three_digits((seconds / 6.0).round() / 10.0))
    } else if seconds < 5400.0 {
        format!("{:.0} min", seconds / 60.0)
    } else {
        format!("{} h", three_digits((seconds / 360.0).round() / 10.0))
    }
}

/// A latency in milliseconds, as the number alone: `0.84`, `12.3`, `1250`.
pub fn fmt_ms(ms: f64) -> String {
    three_digits(ms)
}

// ---------------------------------------------------------------------------
// Reading the reports
// ---------------------------------------------------------------------------

fn f64_at(value: &Value, path: &[&str]) -> Option<f64> {
    path.iter().try_fold(value, |v, key| v.get(key))?.as_f64()
}

fn u64_at(value: &Value, path: &[&str]) -> Option<u64> {
    path.iter().try_fold(value, |v, key| v.get(key))?.as_u64()
}

fn str_at<'a>(value: &'a Value, path: &[&str]) -> Option<&'a str> {
    path.iter().try_fold(value, |v, key| v.get(key))?.as_str()
}

fn bool_at(value: &Value, path: &[&str]) -> Option<bool> {
    path.iter().try_fold(value, |v, key| v.get(key))?.as_bool()
}

/// Why an import report is not a result for the table, if it is not: it must
/// have finished and loaded every node and edge type. A `--types` subset also
/// ends `done`, with fewer nodes and edges than the SNB graph has.
fn import_refusal(report: &Value) -> Option<&'static str> {
    if str_at(report, &["status"]) != Some("done") {
        Some("the import did not finish")
    } else if bool_at(report, &["dataset", "complete_topology"]) != Some(true) {
        Some("it did not import all 8 node and 23 edge types")
    } else {
        None
    }
}

/// Why an export report is not a result for the table, if it is not: it must
/// have finished, and written as many nodes and edges as the graph holds.
fn export_refusal(report: &Value) -> Option<&'static str> {
    if str_at(report, &["status"]) != Some("done") {
        Some("the export did not finish")
    } else if bool_at(report, &["counts_match_graph"]) != Some(true) {
        Some("its node and edge counts were not confirmed against the graph")
    } else {
        None
    }
}

/// The first report that is a result, with a note for each one passed over.
fn first_publishable<'a>(
    reports: &'a [(String, Value)],
    refusal: fn(&Value) -> Option<&'static str>,
    notes: &mut Vec<String>,
) -> Option<&'a (String, Value)> {
    for entry in reports {
        match refusal(&entry.1) {
            None => return Some(entry),
            Some(why) => notes.push(format!("not used: {}: {why}", entry.0)),
        }
    }
    None
}

/// Whether a ladder stage is a rate the graph sustained: almost nothing failed
/// or was dropped by the load generator, and a stage of a ladder that writes
/// (`writes`) has a durability audit that passed. A write stage with no audit
/// was never checked, which is not a pass.
fn stage_is_clean(stage: &Value, writes: bool) -> bool {
    let offered = u64_at(stage, &["offered"]).unwrap_or(0);
    let failed = u64_at(stage, &["errors_total"]).unwrap_or(0)
        + u64_at(stage, &["dropped_client_cap"]).unwrap_or(0);
    if offered == 0 || failed as f64 > MAX_FAILED_SHARE * offered as f64 {
        return false;
    }
    match stage.get("write_audit") {
        Some(audit) if !audit.is_null() => {
            audit.get("within_unknown_bounds").and_then(Value::as_bool) == Some(true)
        }
        _ => !writes,
    }
}

/// The clean stage with the highest value of `rate`, over every ladder report of `mode`.
fn best_stage<'a>(
    ladders: &'a [(String, Value)],
    mode: &str,
    rate: fn(&Value) -> Option<f64>,
) -> Option<(&'a str, &'a Value, f64)> {
    ladders
        .iter()
        .filter(|(_, report)| str_at(report, &["mode"]) == Some(mode))
        .flat_map(|(name, report)| {
            report
                .get("stages")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(move |stage| (name.as_str(), stage))
        })
        .filter(|(_, stage)| stage_is_clean(stage, mode != "read"))
        .filter_map(|(name, stage)| rate(stage).map(|r| (name, stage, r)))
        .filter(|(_, _, r)| *r > 0.0)
        .max_by(|a, b| a.2.total_cmp(&b.2))
}

fn achieved(stage: &Value) -> Option<f64> {
    f64_at(stage, &["achieved_ok_rps"])
}

/// Queued writes are counted when they commit, not when they are accepted.
fn queued_committed(stage: &Value) -> Option<f64> {
    f64_at(stage, &["write_audit", "queued_commit_tps"])
}

fn stage_note(field: &str, name: &str, stage: &Value) -> String {
    format!(
        "{field}: {name}, stage {} ({} offered, {} errors, {} dropped)",
        u64_at(stage, &["stage_index"]).unwrap_or(0) + 1,
        u64_at(stage, &["offered"]).unwrap_or(0),
        u64_at(stage, &["errors_total"]).unwrap_or(0),
        u64_at(stage, &["dropped_client_cap"]).unwrap_or(0),
    )
}

/// A successful algorithm run whose result was verified in the graph.
fn verified_run<'a>(
    algorithms: &'a [(String, Value)],
    algorithm: &str,
) -> Option<(&'a str, &'a Value)> {
    algorithms
        .iter()
        .flat_map(|(name, report)| {
            report
                .get("runs")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .map(move |run| (name.as_str(), run))
        })
        .find(|(_, run)| {
            str_at(run, &["algorithm"]) == Some(algorithm)
                && str_at(run, &["job", "status"]) == Some("succeeded")
                && run
                    .get("write_back")
                    .and_then(|w| w.get("verified"))
                    .and_then(Value::as_bool)
                    == Some(true)
        })
}

/// The job's own duration when the report has it, otherwise the polled one.
fn run_seconds(run: &Value) -> Option<f64> {
    f64_at(run, &["job", "server_seconds"]).or_else(|| f64_at(run, &["wall_seconds"]))
}

/// Build the row, and a note for each value saying which report it came from.
pub fn homepage_row(scale: &str, inputs: &HomepageInputs) -> (HomepageRow, Vec<String>) {
    let missing = || MISSING.to_string();
    let mut notes = Vec::new();
    let mut row = HomepageRow {
        scale: scale.to_uppercase(),
        size: missing(),
        nodes: missing(),
        edges: missing(),
        reads_per_sec: missing(),
        writes_per_sec: missing(),
        mixed_per_sec: missing(),
        query_cost: missing(),
        idle_per_month: missing(),
        import_time: missing(),
        import_cost: missing(),
        export_time: missing(),
        export_cost: missing(),
        page_rank: missing(),
        ppr: missing(),
        wcc: missing(),
        communities: missing(),
        louvain: missing(),
        bfs: missing(),
        sssp: missing(),
        lcc: missing(),
        triangle_count: missing(),
        scc: missing(),
        kcore: missing(),
        algo_cost: missing(),
        read_p50_ms: missing(),
        read_p99_ms: missing(),
        cold_start_ms: missing(),
        measured: false,
    };

    // Import: size, counts, idle cost, import time and cost.
    if let Some((name, import)) = first_publishable(&inputs.imports, import_refusal, &mut notes) {
        notes.push(format!(
            "size, nodes, edges, idlePerMonth, importTime, importCost: {name}"
        ));
        if let Some(bytes) = u64_at(import, &["billed_source_bytes"])
            .or_else(|| u64_at(import, &["local_source_bytes"]))
        {
            row.size = fmt_bytes(bytes);
        }
        if let Some(n) = u64_at(import, &["graph_node_count"]) {
            row.nodes = fmt_count(n);
        }
        if let Some(n) = u64_at(import, &["graph_edge_count"]) {
            row.edges = fmt_count(n);
        }
        if let Some(usd) = f64_at(import, &["estimated_customer_storage_usd_per_month"]) {
            row.idle_per_month = fmt_usd(usd);
        }
        if let Some(seconds) = f64_at(import, &["import_wall_seconds"]) {
            row.import_time = fmt_duration(seconds);
        }
        if let Some(usd) = f64_at(import, &["estimated_customer_import_usd"]).or_else(|| {
            u64_at(import, &["billed_source_bytes"])
                .or_else(|| u64_at(import, &["local_source_bytes"]))
                .map(crate::pricing::import_usd)
        }) {
            row.import_cost = fmt_usd(usd);
        }
    }

    // Export.
    if let Some((name, export)) = first_publishable(&inputs.exports, export_refusal, &mut notes) {
        notes.push(format!("exportTime, exportCost: {name}"));
        if let Some(seconds) =
            f64_at(export, &["server_seconds"]).or_else(|| f64_at(export, &["wall_seconds"]))
        {
            row.export_time = fmt_duration(seconds);
        }
        if let Some(usd) = f64_at(export, &["estimated_customer_export_usd"]) {
            row.export_cost = fmt_usd(usd);
        }
    }

    // Reads: the highest rate a read ladder sustained, and that stage's latency and cost.
    if let Some((name, stage, rate)) = best_stage(&inputs.ladders, "read", achieved) {
        notes.push(stage_note(
            "readsPerSec, queryCost, readP50Ms, readP99Ms",
            name,
            stage,
        ));
        row.reads_per_sec = fmt_rate(rate);
        if let Some(usd) = f64_at(stage, &["estimated_query_cost_per_million_usd"]) {
            row.query_cost = format!("{} / 1M", fmt_usd(usd));
        }
        let latency = |quantile: &str| {
            f64_at(stage, &["read_latency_ms", quantile])
                .or_else(|| f64_at(stage, &["ok_latency_ms", quantile]))
        };
        if let Some(ms) = latency("p50_ms") {
            row.read_p50_ms = fmt_ms(ms);
        }
        if let Some(ms) = latency("p99_ms") {
            row.read_p99_ms = fmt_ms(ms);
        }
    }

    // Writes: synchronous writes when measured; otherwise queued writes, at the rate they committed.
    if let Some((name, stage, rate)) = best_stage(&inputs.ladders, "sync-write", achieved) {
        notes.push(stage_note("writesPerSec (synchronous)", name, stage));
        row.writes_per_sec = fmt_rate(rate);
    } else if let Some((name, stage, rate)) =
        best_stage(&inputs.ladders, "queued-write", queued_committed)
    {
        notes.push(stage_note(
            "writesPerSec (queued, committed rate)",
            name,
            stage,
        ));
        row.writes_per_sec = fmt_rate(rate);
    }

    if let Some((name, stage, rate)) = best_stage(&inputs.ladders, "mixed", achieved) {
        notes.push(stage_note("mixedPerSec", name, stage));
        row.mixed_per_sec = fmt_rate(rate);
    }

    // Algorithms: only runs that succeeded and whose result was read back.
    let mut algo_usd = 0.0;
    let mut algos_priced = 0;
    for (algorithm, field) in [
        ("pagerank", "pageRank"),
        ("ppr", "ppr"),
        ("wcc", "wcc"),
        ("cdlp", "communities"),
        ("louvain", "louvain"),
        ("bfs", "bfs"),
        ("sssp", "sssp"),
        ("lcc", "lcc"),
        ("triangle_count", "triangleCount"),
        ("scc", "scc"),
        ("kcore", "kcore"),
    ] {
        let Some((name, run)) = verified_run(&inputs.algorithms, algorithm) else {
            continue;
        };
        let usd = f64_at(run, &["estimated_customer_usd"]);
        if let Some(cost) = usd {
            notes.push(format!("{field}: {name} ({})", fmt_usd(cost)));
            algo_usd += cost;
            algos_priced += 1;
        } else {
            notes.push(format!("{field}: {name}"));
        }
        if let Some(seconds) = run_seconds(run) {
            let text = fmt_duration(seconds);
            match algorithm {
                "pagerank" => row.page_rank = text,
                "ppr" => row.ppr = text,
                "wcc" => row.wcc = text,
                "cdlp" => row.communities = text,
                "louvain" => row.louvain = text,
                "bfs" => row.bfs = text,
                "sssp" => row.sssp = text,
                "lcc" => row.lcc = text,
                "triangle_count" => row.triangle_count = text,
                "scc" => row.scc = text,
                _ => row.kcore = text,
            }
        }
    }
    if algos_priced > 0 {
        notes.push(format!(
            "algoCost: the sum over {algos_priced} verified run(s)"
        ));
        row.algo_cost = fmt_usd(algo_usd);
    }

    // Cold start: the median of the point lookups the service itself reported as cold opens.
    let cold = inputs
        .matrices
        .iter()
        .filter_map(|(name, report)| {
            let shape = report
                .get("shapes")?
                .as_array()?
                .iter()
                .find(|s| str_at(s, &["name"]) == Some("point_lookup"))?;
            let p50 = f64_at(shape, &["cold_summary", "p50_ms"])?;
            let verified = u64_at(shape, &["cold", "verified_cold"]).unwrap_or(0);
            Some((name.as_str(), p50, verified))
        })
        .max_by_key(|(_, _, verified)| *verified);
    if let Some((name, p50, verified)) = cold {
        notes.push(format!(
            "coldStartMs: {name}, point_lookup, median of {verified} verified cold request(s)"
        ));
        row.cold_start_ms = fmt_ms(p50);
    }

    let values = [
        &row.size,
        &row.nodes,
        &row.edges,
        &row.reads_per_sec,
        &row.writes_per_sec,
        &row.mixed_per_sec,
        &row.query_cost,
        &row.idle_per_month,
        &row.import_time,
        &row.import_cost,
        &row.export_time,
        &row.export_cost,
        &row.page_rank,
        &row.ppr,
        &row.wcc,
        &row.communities,
        &row.louvain,
        &row.bfs,
        &row.sssp,
        &row.lcc,
        &row.triangle_count,
        &row.scc,
        &row.kcore,
        &row.algo_cost,
        &row.read_p50_ms,
        &row.read_p99_ms,
        &row.cold_start_ms,
    ];
    row.measured = values.iter().any(|v| v.as_str() != MISSING);
    (row, notes)
}

/// Which kind of report a file name says it is.
fn kind_of(file_name: &str) -> Option<&'static str> {
    let lower = file_name.to_ascii_lowercase();
    if !lower.ends_with(".json") {
        return None;
    }
    ["import", "export", "ladder", "algorithms", "matrix"]
        .into_iter()
        .find(|kind| lower.starts_with(kind))
}

/// Read every report of `scale` under `dir`.
pub fn load_inputs(dir: &Path, scale: &str) -> Result<HomepageInputs> {
    let mut names: Vec<PathBuf> = std::fs::read_dir(dir)
        .with_context(|| format!("failed to read {}", dir.display()))?
        .filter_map(|entry| entry.ok().map(|e| e.path()))
        .filter(|path| path.is_file())
        .collect();
    names.sort();

    let mut inputs = HomepageInputs::default();
    for path in names {
        let name = path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();
        let Some(kind) = kind_of(&name) else {
            continue;
        };
        let text = std::fs::read_to_string(&path)
            .with_context(|| format!("failed to read {}", path.display()))?;
        let Ok(report) = serde_json::from_str::<Value>(&text) else {
            eprintln!("skipping {name}: not JSON");
            continue;
        };
        match str_at(&report, &["scale"]) {
            Some(found) if found.eq_ignore_ascii_case(scale) => {}
            Some(found) => {
                eprintln!("skipping {name}: it is a {found} report");
                continue;
            }
            None => {
                eprintln!("skipping {name}: it names no scale");
                continue;
            }
        }
        let list = match kind {
            "import" => &mut inputs.imports,
            "export" => &mut inputs.exports,
            "ladder" => &mut inputs.ladders,
            "algorithms" => &mut inputs.algorithms,
            _ => &mut inputs.matrices,
        };
        list.push((name, report));
    }
    Ok(inputs)
}

pub fn run_homepage(args: HomepageArgs) -> Result<()> {
    if !args.dir.is_dir() {
        bail!("{} is not a directory", args.dir.display());
    }
    let inputs = load_inputs(&args.dir, &args.scale)?;
    let (row, notes) = homepage_row(&args.scale, &inputs);
    for note in &notes {
        eprintln!("{note}");
    }
    if !row.measured {
        eprintln!(
            "no report of scale {} in {}",
            args.scale,
            args.dir.display()
        );
    }
    println!("{}", serde_json::to_string_pretty(&row)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snb::test_support::TempDir;
    use serde_json::json;

    fn stage(index: u64, offered: u64, ok: u64, errors: u64, rps: f64) -> Value {
        json!({
            "stage_index": index,
            "offered": offered,
            "completed_ok": ok,
            "errors_total": errors,
            "dropped_client_cap": 0,
            "achieved_ok_rps": rps,
            "estimated_query_cost_per_million_usd": 3.12,
            "read_latency_ms": {"p50_ms": 12.34, "p95_ms": 30.0, "p99_ms": 48.7},
            "ok_latency_ms": {"p50_ms": 99.0, "p99_ms": 999.0},
            "write_audit": null,
        })
    }

    fn full_inputs() -> HomepageInputs {
        let import = json!({
            "scale": "sf300", "status": "done",
            "dataset": {"complete_topology": true},
            "billed_source_bytes": 465_000_000_000u64,
            "graph_node_count": 893_000_000u64, "graph_edge_count": 3_370_000_000u64,
            "estimated_customer_storage_usd_per_month": 46.5,
            "import_wall_seconds": 840.0,
            "estimated_customer_import_usd": 9.3,
        });
        let export = json!({
            "scale": "sf300", "status": "done", "counts_match_graph": true,
            "wall_seconds": 1300.0, "server_seconds": 1262.0,
            "estimated_customer_export_usd": 9.3,
        });
        let read = json!({
            "scale": "sf300", "mode": "read",
            "stages": [
                stage(0, 300_000, 300_000, 0, 10_000.0),
                stage(1, 580_000, 579_600, 400, 19_320.0),
                // The top stage answered more requests, but one in ten failed.
                stage(2, 900_000, 810_000, 90_000, 27_000.0),
            ],
        });
        let mut sync_stage = stage(0, 3_000, 3_000, 0, 100.0);
        sync_stage["write_audit"] =
            json!({"within_unknown_bounds": true, "queued_commit_tps": null});
        let sync = json!({"scale": "sf300", "mode": "sync-write", "stages": [sync_stage]});
        let mixed = json!({
            "scale": "sf300", "mode": "mixed",
            "stages": [{
                "stage_index": 0, "offered": 33_000, "errors_total": 10, "dropped_client_cap": 0,
                "achieved_ok_rps": 1_099.6,
                "write_audit": {"within_unknown_bounds": true},
            }],
        });
        let run = |algorithm: &str, server: f64, usd: f64| {
            json!({
                "algorithm": algorithm, "wall_seconds": server + 4.0,
                "job": {"status": "succeeded", "server_seconds": server},
                "estimated_customer_usd": usd,
                "write_back": {"verified": true},
            })
        };
        let algorithms = json!({
            "scale": "sf300",
            "runs": [
                run("pagerank", 60.535, 0.2701),
                run("ppr", 58.2, 0.25),
                run("wcc", 38.2, 0.21),
                run("cdlp", 71.102, 0.299),
                run("louvain", 94.0, 0.41),
                run("bfs", 45.654, 0.2285),
                run("sssp", 52.3, 0.26),
                run("lcc", 120.0, 0.55),
                run("triangle_count", 118.4, 0.54),
                run("scc", 44.1, 0.22),
                run("kcore", 49.8, 0.24),
            ],
        });
        let matrix = json!({
            "scale": "sf300",
            "shapes": [
                {"name": "hop1_knows", "cold": {"verified_cold": 3}, "cold_summary": {"p50_ms": 5000.0}},
                {"name": "point_lookup", "cold": {"verified_cold": 3}, "cold_summary": {"p50_ms": 842.4}},
            ],
        });
        HomepageInputs {
            imports: vec![("import.json".to_string(), import)],
            exports: vec![("export.json".to_string(), export)],
            ladders: vec![
                ("ladder-read.json".to_string(), read),
                ("ladder-sync.json".to_string(), sync),
                ("ladder-mixed.json".to_string(), mixed),
            ],
            algorithms: vec![("algorithms.json".to_string(), algorithms)],
            matrices: vec![("matrix-cold.json".to_string(), matrix)],
        }
    }

    #[test]
    fn a_full_set_of_reports_fills_every_column() {
        let (row, notes) = homepage_row("sf300", &full_inputs());
        assert_eq!(
            row,
            HomepageRow {
                scale: "SF300".to_string(),
                size: "465 GB".to_string(),
                nodes: "893M".to_string(),
                edges: "3.37B".to_string(),
                reads_per_sec: "19,300/s".to_string(),
                writes_per_sec: "100/s".to_string(),
                mixed_per_sec: "1,100/s".to_string(),
                query_cost: "$3.12 / 1M".to_string(),
                idle_per_month: "$46.50".to_string(),
                import_time: "14 min".to_string(),
                import_cost: "$9.30".to_string(),
                export_time: "21 min".to_string(),
                export_cost: "$9.30".to_string(),
                page_rank: "61 s".to_string(),
                ppr: "58 s".to_string(),
                wcc: "38 s".to_string(),
                communities: "71 s".to_string(),
                louvain: "1.6 min".to_string(),
                bfs: "46 s".to_string(),
                sssp: "52 s".to_string(),
                lcc: "2 min".to_string(),
                triangle_count: "2 min".to_string(),
                scc: "44 s".to_string(),
                kcore: "50 s".to_string(),
                algo_cost: "$3.48".to_string(),
                read_p50_ms: "12.3".to_string(),
                read_p99_ms: "48.7".to_string(),
                cold_start_ms: "842".to_string(),
                measured: true,
            }
        );
        // The read rate is the cleanest high stage, not the one that shed a tenth of its load.
        assert!(
            notes
                .iter()
                .any(|n| n.contains("ladder-read.json, stage 2"))
        );
        assert!(
            notes
                .iter()
                .any(|n| n.contains("writesPerSec (synchronous)"))
        );
    }

    #[test]
    fn the_row_serializes_with_the_homepage_field_names() {
        let (row, _) = homepage_row("sf300", &full_inputs());
        let json = serde_json::to_value(&row).unwrap();
        let mut keys: Vec<&str> = json
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        let mut expected = vec![
            "scale",
            "size",
            "nodes",
            "edges",
            "readsPerSec",
            "writesPerSec",
            "mixedPerSec",
            "queryCost",
            "idlePerMonth",
            "importTime",
            "importCost",
            "exportTime",
            "exportCost",
            "pageRank",
            "ppr",
            "wcc",
            "communities",
            "louvain",
            "bfs",
            "sssp",
            "lcc",
            "triangleCount",
            "scc",
            "kcore",
            "algoCost",
            "readP50Ms",
            "readP99Ms",
            "coldStartMs",
            "measured",
        ];
        expected.sort_unstable();
        assert_eq!(keys, expected);
        assert_eq!(json["readsPerSec"], "19,300/s");
        assert_eq!(json["measured"], true);
    }

    #[test]
    fn missing_reports_leave_dashes() {
        let (row, notes) = homepage_row("sf1", &HomepageInputs::default());
        assert_eq!(row.scale, "SF1");
        assert!(!row.measured);
        assert!(notes.is_empty());
        let json = serde_json::to_value(&row).unwrap();
        for (key, value) in json.as_object().unwrap() {
            if key != "scale" && key != "measured" {
                assert_eq!(value, MISSING, "{key}");
            }
        }

        // Only an import: its columns are filled, the rest stay dashes.
        let only_import = HomepageInputs {
            imports: full_inputs().imports,
            ..HomepageInputs::default()
        };
        let (row, _) = homepage_row("sf300", &only_import);
        assert_eq!(row.import_time, "14 min");
        assert_eq!(row.export_time, MISSING);
        assert_eq!(row.reads_per_sec, MISSING);
        assert_eq!(row.algo_cost, MISSING);
        assert!(row.measured);
    }

    #[test]
    fn a_write_stage_nobody_audited_is_not_published() {
        // The sync-write stage has no audit: its increments were never checked.
        let mut inputs = full_inputs();
        inputs.ladders[1].1["stages"][0]["write_audit"] = Value::Null;
        let (row, _) = homepage_row("sf300", &inputs);
        assert_eq!(row.writes_per_sec, MISSING);
        // A read stage needs no audit.
        assert_eq!(row.reads_per_sec, "19,300/s");
    }

    #[test]
    fn requests_the_load_generator_dropped_count_as_failures() {
        let mut inputs = full_inputs();
        // No request failed, but the client could not send 10,000 of 580,000.
        inputs.ladders[0].1["stages"][1]["errors_total"] = json!(0);
        inputs.ladders[0].1["stages"][1]["dropped_client_cap"] = json!(10_000);
        let (row, _) = homepage_row("sf300", &inputs);
        // The 19,320/s stage is no longer a sustained rate; the stage below it is.
        assert_eq!(row.reads_per_sec, "10,000/s");
        // Exactly 1% is still within the limit.
        inputs.ladders[0].1["stages"][1]["dropped_client_cap"] = json!(5_800);
        let (row, _) = homepage_row("sf300", &inputs);
        assert_eq!(row.reads_per_sec, "19,300/s");
    }

    #[test]
    fn failed_or_unverified_results_are_not_published() {
        let mut inputs = full_inputs();
        inputs.imports[0].1["status"] = json!("failed");
        inputs.exports[0].1["status"] = json!("timedOut");
        // PageRank succeeded, but its result was not found in the graph.
        inputs.algorithms[0].1["runs"][0]["write_back"]["verified"] = json!(false);
        // BFS failed.
        inputs.algorithms[0].1["runs"][5]["job"]["status"] = json!("failed");
        // The synchronous write stage lost or doubled an increment.
        inputs.ladders[1].1["stages"][0]["write_audit"]["within_unknown_bounds"] = json!(false);
        // No request of the cold round was reported cold by the service.
        inputs.matrices[0].1["shapes"][1]["cold_summary"] = Value::Null;

        let (row, _) = homepage_row("sf300", &inputs);
        assert_eq!(row.size, MISSING);
        assert_eq!(row.import_time, MISSING);
        assert_eq!(row.export_cost, MISSING);
        assert_eq!(row.page_rank, MISSING);
        assert_eq!(row.bfs, MISSING);
        assert_eq!(row.wcc, "38 s");
        // The cost counts the nine verified runs only ($3.4776 - $0.2701 - $0.2285 = $2.9790).
        assert_eq!(row.algo_cost, "$2.98");
        assert_eq!(row.writes_per_sec, MISSING);
        assert_eq!(row.cold_start_ms, MISSING);
        assert_eq!(row.reads_per_sec, "19,300/s");
    }

    #[test]
    fn a_finished_report_that_failed_its_own_check_is_not_published() {
        // A `--types` subset ends `done` with fewer nodes and edges than SNB has.
        let mut inputs = full_inputs();
        inputs.imports[0].1["dataset"]["complete_topology"] = json!(false);
        // The export wrote fewer rows than the graph holds.
        inputs.exports[0].1["counts_match_graph"] = json!(false);
        let (row, notes) = homepage_row("sf300", &inputs);
        for value in [&row.size, &row.nodes, &row.edges, &row.idle_per_month] {
            assert_eq!(value, MISSING);
        }
        assert_eq!(
            (row.import_time.as_str(), row.import_cost.as_str()),
            (MISSING, MISSING)
        );
        assert_eq!(
            (row.export_time.as_str(), row.export_cost.as_str()),
            (MISSING, MISSING)
        );
        assert!(notes.iter().any(|n| n.contains("not used: import.json")));
        assert!(notes.iter().any(|n| n.contains("not used: export.json")));
        // The other columns still come from their own reports.
        assert_eq!(row.reads_per_sec, "19,300/s");

        // A check that was never made is not a pass either.
        let mut inputs = full_inputs();
        inputs.imports[0]
            .1
            .as_object_mut()
            .unwrap()
            .remove("dataset");
        inputs.exports[0].1["counts_match_graph"] = Value::Null;
        let (row, _) = homepage_row("sf300", &inputs);
        assert_eq!(
            (row.nodes.as_str(), row.export_time.as_str()),
            (MISSING, MISSING)
        );

        // A complete import later in the directory is used in place of the subset.
        let mut inputs = full_inputs();
        let complete = inputs.imports[0].clone();
        inputs.imports[0].1["dataset"]["complete_topology"] = json!(false);
        inputs.imports[0].1["graph_node_count"] = json!(5);
        inputs
            .imports
            .push(("import-full.json".to_string(), complete.1));
        let (row, notes) = homepage_row("sf300", &inputs);
        assert_eq!(row.nodes, "893M");
        assert!(
            notes
                .iter()
                .any(|n| n.contains("importCost: import-full.json"))
        );
    }

    #[test]
    fn queued_writes_count_at_their_committed_rate() {
        let mut inputs = full_inputs();
        inputs.ladders.remove(1);
        let mut queued_stage = stage(0, 30_000, 30_000, 0, 1_000.0);
        // Accepted at 1,000 a second, committed at 640 once the backlog drained.
        queued_stage["write_audit"] =
            json!({"within_unknown_bounds": true, "queued_commit_tps": 640.0});
        inputs.ladders.push((
            "ladder-queued.json".to_string(),
            json!({"scale": "sf300", "mode": "queued-write", "stages": [queued_stage]}),
        ));
        let (row, notes) = homepage_row("sf300", &inputs);
        assert_eq!(row.writes_per_sec, "640/s");
        assert!(notes.iter().any(|n| n.contains("queued, committed rate")));
    }

    #[test]
    fn numbers_are_formatted_as_the_homepage_shows_them() {
        assert_eq!(fmt_count(893_000_000), "893M");
        assert_eq!(fmt_count(3_370_000_000), "3.37B");
        assert_eq!(fmt_count(3_181_724), "3.18M");
        assert_eq!(fmt_count(17_256_038), "17.3M");
        assert_eq!(fmt_count(10_000_000), "10M");
        assert_eq!(fmt_count(9_892), "9.89K");
        assert_eq!(fmt_count(512), "512");

        assert_eq!(fmt_bytes(465_000_000_000), "465 GB");
        assert_eq!(fmt_bytes(1_200_000_000_000), "1.2 TB");
        assert_eq!(fmt_bytes(873_400_000), "873 MB");

        assert_eq!(fmt_rate(19_000.0), "19,000/s");
        assert_eq!(fmt_rate(19_342.7), "19,300/s");
        assert_eq!(fmt_rate(1_234_567.0), "1,230,000/s");
        assert_eq!(fmt_rate(87.44), "87.4/s");
        assert_eq!(fmt_rate(999.6), "1000/s");

        assert_eq!(fmt_usd(9.3), "$9.30");
        assert_eq!(fmt_usd(1234.4), "$1,234");
        assert_eq!(fmt_usd(0.2701), "$0.27");
        assert_eq!(fmt_usd(0.0012), "$0.0012");
        assert_eq!(fmt_usd(0.00038), "$0.00038");
        assert_eq!(fmt_usd(0.0), "$0.00");

        assert_eq!(fmt_duration(0.74), "0.74 s");
        assert_eq!(fmt_duration(5.84), "5.84 s");
        assert_eq!(fmt_duration(42.4), "42 s");
        assert_eq!(fmt_duration(150.0), "2.5 min");
        assert_eq!(fmt_duration(840.0), "14 min");
        assert_eq!(fmt_duration(8_280.0), "2.3 h");

        assert_eq!(fmt_ms(0.842), "0.84");
        assert_eq!(fmt_ms(12.34), "12.3");
        assert_eq!(fmt_ms(1250.4), "1250");
    }

    #[test]
    fn reports_are_read_from_a_directory_by_name_and_scale() {
        let dir = TempDir::new("homepage");
        let write = |name: &str, value: &Value| {
            std::fs::write(dir.path().join(name), value.to_string()).unwrap();
        };
        let inputs = full_inputs();
        write("import.json", &inputs.imports[0].1);
        write("export.json", &inputs.exports[0].1);
        write("ladder-read.json", &inputs.ladders[0].1);
        write("ladder-mixed.json", &inputs.ladders[2].1);
        write("algorithms.json", &inputs.algorithms[0].1);
        write("matrix-cold.json", &inputs.matrices[0].1);
        // Another scale's report, a keys file and a stray file are not part of the row.
        write(
            "import-sf1.json",
            &json!({"scale": "sf1", "status": "done", "import_wall_seconds": 1.0,
                "dataset": {"complete_topology": true}}),
        );
        write("keys.json", &json!({"scale": "sf300", "person_keys": []}));
        std::fs::write(dir.path().join("ladder-notes.txt"), "not a report").unwrap();
        std::fs::write(dir.path().join("matrix-broken.json"), "{").unwrap();

        let loaded = load_inputs(dir.path(), "SF300").unwrap();
        assert_eq!(loaded.imports.len(), 1);
        assert_eq!(loaded.ladders.len(), 2);
        assert_eq!(loaded.matrices.len(), 1);
        let (row, _) = homepage_row("SF300", &loaded);
        assert_eq!(row.import_time, "14 min");
        assert_eq!(row.reads_per_sec, "19,300/s");
        assert_eq!(row.writes_per_sec, MISSING);
        assert_eq!(row.cold_start_ms, "842");

        assert!(load_inputs(&dir.path().join("absent"), "sf300").is_err());
    }
}
