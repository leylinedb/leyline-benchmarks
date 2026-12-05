use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use base64::Engine as _;
use chrono::{DateTime, SecondsFormat, Utc};
use clap::{Args, Subcommand};
use hdrhistogram::Histogram;
use hdrhistogram::serialization::Deserializer;

use crate::homepage::{HomepageArgs, run_homepage};
use crate::ladder::{
    ArrivalProcess, HistogramSummary, LadderReport, RetryCounts, SecondBucket, StageCost,
    StageReport, WriteAudit, achieved_ok_rps, offered_rps, queued_commit_tps, summarize_histogram,
};

#[derive(Subcommand, Debug)]
pub enum ReportCommand {
    /// Print one homepage benchmark row, as JSON, from the reports of one scale in a directory.
    Homepage(HomepageArgs),
}

#[derive(Args, Debug)]
#[command(args_conflicts_with_subcommands = true)]
pub struct ReportArgs {
    #[command(subcommand)]
    pub command: Option<ReportCommand>,

    /// One or more ladder JSON files (e.g., from distributed workers) to merge and summarize.
    #[arg(long, num_args = 1..)]
    pub ladder_files: Vec<PathBuf>,

    /// Optional path to write the merged JSON ladder report.
    #[arg(long)]
    pub merged_out: Option<PathBuf>,

    /// The share of each stage during which every worker must have been
    /// sending load for the files to count as one run.
    #[arg(long, default_value_t = 0.9)]
    pub min_overlap: f64,
}

fn decode_hist(b64: &str) -> Result<Histogram<u64>> {
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64)?;
    let mut cursor = std::io::Cursor::new(bytes);
    let mut h: Histogram<u64> = Deserializer::new().deserialize(&mut cursor)?;
    h.auto(true);
    Ok(h)
}

fn merge_hist_opt<'a>(
    items: impl Iterator<Item = &'a Option<HistogramSummary>>,
) -> Result<Option<HistogramSummary>> {
    let mut merged: Option<Histogram<u64>> = None;
    for item in items.flatten() {
        let h = decode_hist(&item.hdr_v2_base64)?;
        match &mut merged {
            Some(acc) => acc.add(&h)?,
            None => merged = Some(h),
        }
    }
    Ok(merged.as_ref().and_then(summarize_histogram))
}

fn parse_utc(text: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(text)
        .with_context(|| format!("'{text}' is not an RFC 3339 time"))?
        .with_timezone(&Utc))
}

fn worker_label(report: &LadderReport) -> String {
    report.worker_ids.join("+")
}

/// The share of a stage's window during which every worker was sending load.
pub fn common_overlap_fraction(
    windows: &[(DateTime<Utc>, DateTime<Utc>)],
    stage_seconds: u64,
) -> f64 {
    let latest_start = windows.iter().map(|w| w.0).max();
    let earliest_end = windows.iter().map(|w| w.1).min();
    match (latest_start, earliest_end) {
        (Some(start), Some(end)) => {
            let shared_ms = (end - start).num_milliseconds().max(0) as f64;
            (shared_ms / 1000.0 / stage_seconds.max(1) as f64).min(1.0)
        }
        _ => 0.0,
    }
}

/// Refuse to add up reports that are not the workers of one run. Summing the
/// rates of two files is only meaningful when both loaded the same graph, in
/// the same way, at the same time.
fn validate_same_run(reports: &[LadderReport], min_overlap: f64) -> Result<()> {
    let first = reports
        .first()
        .context("at least one ladder file is required")?;
    let first_label = worker_label(first);

    let mut seen_workers = BTreeSet::new();
    for report in reports {
        for worker in &report.worker_ids {
            if !seen_workers.insert(worker.as_str()) {
                bail!(
                    "worker '{worker}' appears twice: either the same ladder file was given more \
                     than once, or two workers ran with the same --worker-id. Give each worker \
                     its own --worker-id."
                );
            }
        }
    }

    for other in &reports[1..] {
        let label = worker_label(other);
        let differs = |what: &str, a: &str, b: &str| -> Result<()> {
            if a != b {
                bail!("{what} differs: worker {first_label} has '{a}', worker {label} has '{b}'");
            }
            Ok(())
        };
        differs("graph_id", &first.graph_id, &other.graph_id)?;
        differs("scale", &first.scale, &other.scale)?;
        differs("endpoint", &first.endpoint, &other.endpoint)?;
        differs("mode", &first.mode.to_string(), &other.mode.to_string())?;
        differs(
            "arrival",
            &first.arrival.to_string(),
            &other.arrival.to_string(),
        )?;
        differs(
            "cli_version",
            &first.run.cli_version,
            &other.run.cli_version,
        )?;
        differs("git_sha", &first.run.git_sha, &other.run.git_sha)?;
        differs(
            "api_version",
            &first.run.api_version,
            &other.run.api_version,
        )?;
        differs(
            "http_protocol",
            &first.run.http_protocol,
            &other.run.http_protocol,
        )?;
        if first.stages.len() != other.stages.len() {
            bail!(
                "stage count differs: worker {first_label} ran {}, worker {label} ran {}",
                first.stages.len(),
                other.stages.len()
            );
        }
    }

    if first.arrival == ArrivalProcess::Poisson {
        let mut seeds = BTreeMap::new();
        for report in reports {
            if let Some(previous) = seeds.insert(report.effective_seed, worker_label(report)) {
                bail!(
                    "workers {previous} and {} drew the same arrival times (seed {}): \
                     give each worker its own --worker-id or --seed",
                    worker_label(report),
                    report.effective_seed
                );
            }
        }
    }

    for index in 0..first.stages.len() {
        let stage_seconds = first.stages[index].stage_seconds;
        let mut windows = Vec::with_capacity(reports.len());
        for report in reports {
            let stage = &report.stages[index];
            if stage.stage_seconds != stage_seconds {
                bail!(
                    "stage {} lasts {stage_seconds}s for worker {first_label} and {}s for worker {}",
                    index + 1,
                    stage.stage_seconds,
                    worker_label(report)
                );
            }
            windows.push((
                parse_utc(&stage.started_at_utc)?,
                parse_utc(&stage.ended_at_utc)?,
            ));
        }
        let overlap = common_overlap_fraction(&windows, stage_seconds);
        if overlap < min_overlap {
            bail!(
                "stage {}: the workers ran together for only {:.0}% of the stage \
                 (--min-overlap is {:.0}%); their rates cannot be added",
                index + 1,
                overlap * 100.0,
                min_overlap * 100.0
            );
        }
    }
    Ok(())
}

/// Combine the write audits of every worker of one stage. Each worker wrote to
/// its own counters, so the merged audit lists them all and passes only when
/// every one of them does.
pub fn merge_write_audits(audits: &[&WriteAudit]) -> Result<WriteAudit> {
    let first = audits.first().context("no write audit to merge")?;
    let sum = |f: fn(&WriteAudit) -> u64| audits.iter().map(|a| f(a)).sum::<u64>();

    let mut counters = Vec::new();
    let mut keys = BTreeSet::new();
    for audit in audits {
        for counter in &audit.counters {
            if !keys.insert(counter.key.as_str()) {
                bail!("counter {} is audited by two workers", counter.key);
            }
            counters.push(counter.clone());
        }
    }
    let mut rejection_reasons = BTreeMap::new();
    for audit in audits {
        for (reason, count) in &audit.queued_rejection_reasons {
            *rejection_reasons.entry(reason.clone()).or_insert(0) += *count;
        }
    }
    let retries = audits
        .iter()
        .fold(RetryCounts::default(), |acc, a| RetryCounts {
            requests_retried: acc.requests_retried + a.retries.requests_retried,
            retry_attempts: acc.retry_attempts + a.retries.retry_attempts,
            retried_ok: acc.retried_ok + a.retries.retried_ok,
            retries_exhausted: acc.retries_exhausted + a.retries.retries_exhausted,
            replayed_responses: acc.replayed_responses + a.retries.replayed_responses,
        });

    let queued_succeeded = sum(|a| a.queued_succeeded);
    // The run's backlog is drained when the slowest worker's is.
    let drain_seconds = audits.iter().map(|a| a.drain_seconds).fold(0.0, f64::max);
    // The workers ran together, so the run's commits span the longest window.
    let commit_window_seconds = audits
        .iter()
        .map(|a| a.commit_window_seconds)
        .fold(0.0, f64::max);
    Ok(WriteAudit {
        counters_seeded: counters.len(),
        sync_acked: sum(|a| a.sync_acked),
        queued_accepted: sum(|a| a.queued_accepted),
        queued_succeeded,
        queued_rejected: sum(|a| a.queued_rejected),
        queued_rejection_reasons: rejection_reasons,
        queued_still_pending: sum(|a| a.queued_still_pending),
        write_outcome_unknown: sum(|a| a.write_outcome_unknown),
        backlog_at_stage_end: sum(|a| a.backlog_at_stage_end),
        drain_seconds,
        commit_window_seconds,
        queued_commit_tps: queued_commit_tps(queued_succeeded, commit_window_seconds),
        queued_commit_lag_ms: merge_hist_opt(audits.iter().map(|a| &a.queued_commit_lag_ms))?,
        queued_commit_lag_note: first.queued_commit_lag_note.clone(),
        queued_visibility_lag_ms: merge_hist_opt(
            audits.iter().map(|a| &a.queued_visibility_lag_ms),
        )?,
        poll_gap_ms: merge_hist_opt(audits.iter().map(|a| &a.poll_gap_ms))?,
        poll_interval_ms: audits.iter().map(|a| a.poll_interval_ms).max().unwrap_or(0),
        retries,
        expected_counter_sum: sum(|a| a.expected_counter_sum),
        observed_counter_sum: sum(|a| a.observed_counter_sum),
        exact_match: audits.iter().all(|a| a.exact_match),
        within_unknown_bounds: audits.iter().all(|a| a.within_unknown_bounds),
        counters,
    })
}

fn merge_timelines(slice: &[&StageReport]) -> Result<Vec<SecondBucket>> {
    let mut by_second: BTreeMap<i64, Vec<&SecondBucket>> = BTreeMap::new();
    for stage in slice {
        for bucket in &stage.timeline {
            by_second
                .entry(bucket.epoch_second)
                .or_default()
                .push(bucket);
        }
    }
    let mut merged = Vec::with_capacity(by_second.len());
    for (epoch_second, buckets) in by_second {
        merged.push(SecondBucket {
            epoch_second,
            completed_ok: buckets.iter().map(|b| b.completed_ok).sum(),
            errors_total: buckets.iter().map(|b| b.errors_total).sum(),
            read_units_total: buckets.iter().map(|b| b.read_units_total).sum(),
            ok_latency_ms: merge_hist_opt(buckets.iter().map(|b| &b.ok_latency_ms))?,
            server_exec_ms: merge_hist_opt(buckets.iter().map(|b| &b.server_exec_ms))?,
            server_open_ms: merge_hist_opt(buckets.iter().map(|b| &b.server_open_ms))?,
        });
    }
    Ok(merged)
}

fn merge_stage(index: usize, slice: &[&StageReport]) -> Result<StageReport> {
    let stage_seconds = slice[0].stage_seconds;
    let sum_f = |f: fn(&StageReport) -> f64| slice.iter().map(|s| f(s)).sum::<f64>();
    let sum_u = |f: fn(&StageReport) -> u64| slice.iter().map(|s| f(s)).sum::<u64>();

    let mut error_counts = BTreeMap::new();
    for stage in slice {
        for (key, count) in &stage.error_counts {
            *error_counts.entry(key.clone()).or_insert(0) += *count;
        }
    }
    let mut starts = Vec::with_capacity(slice.len());
    let mut ends = Vec::with_capacity(slice.len());
    for stage in slice {
        starts.push(parse_utc(&stage.started_at_utc)?);
        ends.push(parse_utc(&stage.ended_at_utc)?);
    }
    let utc = |at: Option<DateTime<Utc>>| {
        at.map(|t| t.to_rfc3339_opts(SecondsFormat::Millis, true))
            .unwrap_or_default()
    };

    let audits: Vec<&WriteAudit> = slice
        .iter()
        .filter_map(|s| s.write_audit.as_ref())
        .collect();
    let write_audit = if audits.is_empty() {
        None
    } else if audits.len() != slice.len() {
        bail!(
            "stage {}: {} of {} workers have no write audit; a partial audit proves nothing",
            index + 1,
            slice.len() - audits.len(),
            slice.len()
        );
    } else {
        Some(merge_write_audits(&audits)?)
    };

    let completed_ok = sum_u(|s| s.completed_ok);
    let offered = sum_u(|s| s.offered);
    let cost = StageCost::merged(slice.iter().map(|s| &s.cost));
    Ok(StageReport {
        stage_index: index,
        // The window any worker was loading the graph in.
        started_at_utc: utc(starts.into_iter().min()),
        ended_at_utc: utc(ends.into_iter().max()),
        offered_rate: sum_f(|s| s.offered_rate),
        read_rate: sum_f(|s| s.read_rate),
        sync_rate: sum_f(|s| s.sync_rate),
        queued_rate: sum_f(|s| s.queued_rate),
        stage_seconds,
        elapsed_seconds: slice.iter().map(|s| s.elapsed_seconds).fold(0.0, f64::max),
        offered,
        offered_rps: offered_rps(offered, stage_seconds),
        dropped_client_cap: sum_u(|s| s.dropped_client_cap),
        completed_ok,
        errors_total: sum_u(|s| s.errors_total),
        achieved_ok_rps: achieved_ok_rps(completed_ok, stage_seconds),
        error_counts,
        read_units_total: sum_u(|s| s.read_units_total),
        estimated_query_cost_per_million_usd: cost.estimated_query_cost_per_million_usd,
        cost,
        ok_latency_ms: merge_hist_opt(slice.iter().map(|s| &s.ok_latency_ms))?,
        error_latency_ms: merge_hist_opt(slice.iter().map(|s| &s.error_latency_ms))?,
        all_attempts_latency_ms: merge_hist_opt(slice.iter().map(|s| &s.all_attempts_latency_ms))?,
        read_latency_ms: merge_hist_opt(slice.iter().map(|s| &s.read_latency_ms))?,
        sync_write_latency_ms: merge_hist_opt(slice.iter().map(|s| &s.sync_write_latency_ms))?,
        queued_accept_latency_ms: merge_hist_opt(
            slice.iter().map(|s| &s.queued_accept_latency_ms),
        )?,
        server_open_ms: merge_hist_opt(slice.iter().map(|s| &s.server_open_ms))?,
        server_exec_ms: merge_hist_opt(slice.iter().map(|s| &s.server_exec_ms))?,
        dispatch_lag_ms: merge_hist_opt(slice.iter().map(|s| &s.dispatch_lag_ms))?,
        timeline: merge_timelines(slice)?,
        write_audit,
    })
}

/// Merge the ladder reports of the workers of one run into one report.
pub fn merge_reports(reports: &[LadderReport], min_overlap: f64) -> Result<LadderReport> {
    validate_same_run(reports, min_overlap)?;
    let first = &reports[0];
    let mut stages = Vec::with_capacity(first.stages.len());
    for index in 0..first.stages.len() {
        let slice: Vec<&StageReport> = reports.iter().map(|r| &r.stages[index]).collect();
        stages.push(merge_stage(index, &slice)?);
    }
    Ok(LadderReport {
        run: first.run.clone(),
        recorded_at_utc: first.recorded_at_utc.clone(),
        endpoint: first.endpoint.clone(),
        graph_id: first.graph_id.clone(),
        scale: first.scale.clone(),
        mode: first.mode,
        arrival: first.arrival,
        seed: first.seed,
        effective_seed: first.effective_seed,
        worker_ids: reports
            .iter()
            .flat_map(|r| r.worker_ids.iter().cloned())
            .collect(),
        max_in_flight: reports.iter().map(|r| r.max_in_flight).sum(),
        rate_card: first.rate_card.clone(),
        stages,
    })
}

fn ms(value: Option<f64>) -> String {
    value
        .map(|v| format!("{v:.1}"))
        .unwrap_or_else(|| "-".to_string())
}

/// A Markdown summary of a ladder report.
pub fn render_markdown(report: &LadderReport) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "Graph `{}` ({}), mode {}, {} arrivals, {} worker(s), {} over CLI {} ({}).\n",
        report.graph_id,
        report.scale,
        report.mode,
        report.arrival,
        report.worker_ids.len(),
        report.run.http_protocol,
        report.run.cli_version,
        report.run.git_sha
    );
    out.push_str(
        "| Stage | Target (req/s) | Sent (req/s) | Achieved OK (req/s) | OK | Errors | Dropped | OK p50 (ms) | OK p95 (ms) | OK p99 (ms) | Error p50 (ms) | All p99 (ms) | Dispatch lag p99 (ms) |\n",
    );
    out.push_str("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n");
    for s in &report.stages {
        let ok = s.ok_latency_ms.as_ref();
        let _ = writeln!(
            out,
            "| {} | {:.0} | {:.1} | {:.1} | {} | {} | {} | {} | {} | {} | {} | {} | {} |",
            s.stage_index + 1,
            s.offered_rate,
            s.offered_rps,
            s.achieved_ok_rps,
            s.completed_ok,
            s.errors_total,
            s.dropped_client_cap,
            ms(ok.map(|h| h.p50_ms)),
            ms(ok.and_then(|h| h.p95_ms)),
            ms(ok.and_then(|h| h.p99_ms)),
            ms(s.error_latency_ms.as_ref().map(|h| h.p50_ms)),
            ms(s.all_attempts_latency_ms.as_ref().and_then(|h| h.p99_ms)),
            ms(s.dispatch_lag_ms.as_ref().and_then(|h| h.p99_ms)),
        );
    }

    if report.stages.iter().any(|s| s.write_audit.is_some()) {
        out.push_str(
            "\n| Stage | Sync acked | Queued accepted | Queued committed | Pending | Unknown outcome | Retries | Visibility lag p50 (ms) | Visibility lag p95 (ms) | Backlog at end | Drain (s) | Counters | Exact | Within bounds |\n",
        );
        out.push_str("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:---|:---|\n");
        for s in &report.stages {
            let Some(a) = &s.write_audit else { continue };
            let lag = a.queued_visibility_lag_ms.as_ref();
            let _ = writeln!(
                out,
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} | {} | {:.1} | {} | {} | {} |",
                s.stage_index + 1,
                a.sync_acked,
                a.queued_accepted,
                a.queued_succeeded,
                a.queued_still_pending,
                a.write_outcome_unknown,
                a.retries.retry_attempts,
                ms(lag.map(|h| h.p50_ms)),
                ms(lag.and_then(|h| h.p95_ms)),
                a.backlog_at_stage_end,
                a.drain_seconds,
                a.counters.len(),
                a.exact_match,
                a.within_unknown_bounds,
            );
        }
    }
    out
}

pub fn run_report(args: ReportArgs) -> Result<()> {
    if let Some(ReportCommand::Homepage(homepage)) = args.command {
        return run_homepage(homepage);
    }
    if args.ladder_files.is_empty() {
        bail!(
            "give --ladder-files <file>..., or use `report homepage --scale <label> --dir <dir>`"
        );
    }
    let mut reports: Vec<LadderReport> = Vec::with_capacity(args.ladder_files.len());
    for p in &args.ladder_files {
        let raw = std::fs::read_to_string(p)
            .with_context(|| format!("failed to read {}", p.display()))?;
        reports.push(serde_json::from_str(&raw).with_context(|| {
            format!(
                "{} is not a ladder report written by this version of the CLI",
                p.display()
            )
        })?);
    }

    let merged = merge_reports(&reports, args.min_overlap)?;
    print!("{}", render_markdown(&merged));

    if let Some(out) = &args.merged_out {
        crate::import::write_json_file(out, &serde_json::to_string_pretty(&merged)?)?;
        eprintln!("Saved merged ladder report to {}", out.display());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ladder::{CounterAudit, WorkloadKind, audit_counters, new_histogram};
    use crate::meta::RunMetadata;
    use crate::pricing::RateCard;

    fn hist(values_ms: impl Iterator<Item = u64>) -> Option<HistogramSummary> {
        let mut h = new_histogram();
        for v in values_ms {
            h.record(v * 1000).unwrap();
        }
        summarize_histogram(&h)
    }

    fn audit(prefix: &str, observed: &[u64]) -> WriteAudit {
        let keys: Vec<String> = (0..observed.len())
            .map(|i| format!("{prefix}:c{i}"))
            .collect();
        let sync = vec![10; observed.len()];
        let queued = vec![5; observed.len()];
        let unknown = vec![0; observed.len()];
        let counters = audit_counters(&keys, &sync, &queued, &unknown, observed);
        WriteAudit {
            counters_seeded: counters.len(),
            sync_acked: 10 * observed.len() as u64,
            queued_accepted: 5 * observed.len() as u64,
            queued_succeeded: 5 * observed.len() as u64,
            queued_rejected: 0,
            queued_rejection_reasons: BTreeMap::new(),
            queued_still_pending: 0,
            write_outcome_unknown: 0,
            backlog_at_stage_end: 2,
            drain_seconds: 1.5,
            // A 30 s window, a 0.2 s tail of late responses, a 1.5 s drain.
            commit_window_seconds: 31.7,
            queued_commit_tps: queued_commit_tps(5 * observed.len() as u64, 31.7),
            queued_commit_lag_ms: None,
            queued_commit_lag_note: "not available".to_string(),
            queued_visibility_lag_ms: hist(100..110),
            poll_gap_ms: hist(100..102),
            poll_interval_ms: 100,
            retries: RetryCounts {
                requests_retried: 1,
                retry_attempts: 2,
                retried_ok: 1,
                retries_exhausted: 0,
                replayed_responses: 1,
            },
            expected_counter_sum: counters.iter().map(|c| c.expected).sum(),
            observed_counter_sum: counters.iter().map(|c| c.observed).sum(),
            exact_match: counters.iter().all(|c| c.delta == 0),
            within_unknown_bounds: counters.iter().all(|c| c.within_bounds),
            counters,
        }
    }

    fn stage(index: usize, start: &str, end: &str, write_audit: Option<WriteAudit>) -> StageReport {
        StageReport {
            stage_index: index,
            started_at_utc: start.to_string(),
            ended_at_utc: end.to_string(),
            offered_rate: 100.0,
            read_rate: 100.0,
            sync_rate: 0.0,
            queued_rate: 0.0,
            stage_seconds: 30,
            elapsed_seconds: 30.2,
            offered: 3000,
            offered_rps: offered_rps(3000, 30),
            dropped_client_cap: 1,
            completed_ok: 2990,
            errors_total: 9,
            achieved_ok_rps: achieved_ok_rps(2990, 30),
            error_counts: BTreeMap::from([("http_429".to_string(), 9)]),
            read_units_total: 5980,
            cost: StageCost::from_counts(2990, 5980, 0, 0, 0),
            estimated_query_cost_per_million_usd: Some(3.08),
            ok_latency_ms: hist(1..=100),
            error_latency_ms: hist(500..=508),
            all_attempts_latency_ms: hist(1..=109),
            read_latency_ms: hist(1..=100),
            sync_write_latency_ms: None,
            queued_accept_latency_ms: None,
            server_open_ms: None,
            server_exec_ms: hist(1..=100),
            dispatch_lag_ms: hist(1..=3),
            timeline: Vec::new(),
            write_audit,
        }
    }

    fn report(worker: &str, seed: u64, stages: Vec<StageReport>) -> LadderReport {
        LadderReport {
            run: RunMetadata {
                cli_version: "0.1.0".to_string(),
                git_sha: "abc1234".to_string(),
                sdk_version: "0.1.0".to_string(),
                api_version: "2026-09-04".to_string(),
                http_protocol: "HTTP/2.0".to_string(),
                recorded_at_utc: "2026-01-01T00:01:00Z".to_string(),
            },
            recorded_at_utc: "2026-01-01T00:01:00Z".to_string(),
            endpoint: "https://api.example.test".to_string(),
            graph_id: "g-1".to_string(),
            scale: "sf1".to_string(),
            mode: WorkloadKind::Read,
            arrival: ArrivalProcess::Poisson,
            seed: 42,
            effective_seed: seed,
            worker_ids: vec![worker.to_string()],
            max_in_flight: 512,
            rate_card: RateCard::published(),
            stages,
        }
    }

    const T0: &str = "2026-01-01T00:00:00.000Z";
    const T30: &str = "2026-01-01T00:00:30.000Z";

    fn pair() -> Vec<LadderReport> {
        vec![
            report("a", 1, vec![stage(0, T0, T30, None)]),
            report(
                "b",
                2,
                vec![stage(
                    0,
                    "2026-01-01T00:00:01.000Z",
                    "2026-01-01T00:00:31.000Z",
                    None,
                )],
            ),
        ]
    }

    #[test]
    fn merges_hdr_histograms_exactly() {
        let s1 = hist(1..=100);
        let s2 = hist(101..=200);
        let merged = merge_hist_opt([&s1, &s2, &None].into_iter())
            .unwrap()
            .unwrap();
        assert_eq!(merged.count, 200);
        assert!((merged.p50_ms - 100.0).abs() <= 1.5);
        assert!((merged.p99_ms.unwrap() - 198.0).abs() <= 2.5);
        assert!(
            merge_hist_opt([&None, &None].into_iter())
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn two_workers_of_one_run_add_up() {
        let merged = merge_reports(&pair(), 0.9).unwrap();
        assert_eq!(merged.worker_ids, vec!["a", "b"]);
        assert_eq!(merged.max_in_flight, 1024);
        let s = &merged.stages[0];
        assert_eq!(s.offered_rate, 200.0);
        assert_eq!(
            (s.offered, s.completed_ok, s.errors_total),
            (6000, 5980, 18)
        );
        assert_eq!(s.dropped_client_cap, 2);
        // The merged rate comes from the merged count, over the one stage window.
        assert!((s.achieved_ok_rps - 5980.0 / 30.0).abs() < 1e-9);
        assert_eq!(s.offered_rps, 200.0);
        assert!(s.achieved_ok_rps <= s.offered_rps);
        assert_eq!(s.error_counts["http_429"], 18);
        assert_eq!(s.cost.read_requests_ok, 5980);
        assert_eq!(s.read_units_total, 11_960);
        // Two read units a request: $3.00 + 2 * $0.04 a million, whatever the worker count.
        let per_million = s.estimated_query_cost_per_million_usd.unwrap();
        assert!((per_million - 3.08).abs() < 1e-9, "{per_million}");
        assert!((s.cost.estimated_customer_read_usd - 5980.0 * 3.08 / 1e6).abs() < 1e-12);
        assert_eq!(s.ok_latency_ms.as_ref().unwrap().count, 200);
        assert_eq!(s.error_latency_ms.as_ref().unwrap().count, 18);
        assert_eq!(s.all_attempts_latency_ms.as_ref().unwrap().count, 218);
        assert_eq!(s.started_at_utc, T0);
        assert_eq!(s.ended_at_utc, "2026-01-01T00:00:31.000Z");
        assert!(s.write_audit.is_none());
    }

    #[test]
    fn a_single_report_passes_through() {
        let one = vec![report(
            "a",
            1,
            vec![stage(0, T0, T30, Some(audit("a", &[15, 15])))],
        )];
        let merged = merge_reports(&one, 0.9).unwrap();
        assert_eq!(merged.stages[0].completed_ok, 2990);
        assert_eq!(merged.stages[0].write_audit, one[0].stages[0].write_audit);
    }

    fn rejected(reports: &[LadderReport]) -> String {
        format!("{:#}", merge_reports(reports, 0.9).unwrap_err())
    }

    #[test]
    fn reports_of_different_runs_are_rejected() {
        let mut other_graph = pair();
        other_graph[1].graph_id = "g-2".to_string();
        assert!(rejected(&other_graph).contains("graph_id differs"));

        let mut other_scale = pair();
        other_scale[1].scale = "sf10".to_string();
        assert!(rejected(&other_scale).contains("scale differs"));

        let mut other_mode = pair();
        other_mode[1].mode = WorkloadKind::Mixed;
        assert!(rejected(&other_mode).contains("mode differs"));

        let mut other_arrival = pair();
        other_arrival[1].arrival = ArrivalProcess::Fixed;
        assert!(rejected(&other_arrival).contains("arrival differs"));

        let mut other_seconds = pair();
        other_seconds[1].stages[0].stage_seconds = 60;
        assert!(rejected(&other_seconds).contains("lasts 30s"));

        let mut other_stage_count = pair();
        other_stage_count[1].stages.clear();
        assert!(rejected(&other_stage_count).contains("stage count differs"));

        let mut other_build = pair();
        other_build[1].run.git_sha = "def5678".to_string();
        assert!(rejected(&other_build).contains("git_sha differs"));

        let mut other_protocol = pair();
        other_protocol[1].run.http_protocol = "HTTP/1.1".to_string();
        assert!(rejected(&other_protocol).contains("http_protocol differs"));
    }

    #[test]
    fn workers_that_did_not_run_together_are_rejected() {
        // The second worker started an hour later: no shared load window.
        let mut apart = pair();
        apart[1].stages[0].started_at_utc = "2026-01-01T01:00:00.000Z".to_string();
        apart[1].stages[0].ended_at_utc = "2026-01-01T01:00:30.000Z".to_string();
        assert!(rejected(&apart).contains("only 0% of the stage"));

        // Ten seconds late: two thirds of the stage is shared.
        let mut late = pair();
        late[1].stages[0].started_at_utc = "2026-01-01T00:00:10.000Z".to_string();
        late[1].stages[0].ended_at_utc = "2026-01-01T00:00:40.000Z".to_string();
        assert!(rejected(&late).contains("only 67% of the stage"));
        assert!(merge_reports(&late, 0.5).is_ok());

        let utc = |s: &str| parse_utc(s).unwrap();
        assert_eq!(common_overlap_fraction(&[(utc(T0), utc(T30))], 30), 1.0);
        assert_eq!(common_overlap_fraction(&[], 30), 0.0);
    }

    #[test]
    fn the_same_file_twice_is_rejected() {
        let mut twice = pair();
        twice[1] = twice[0].clone();
        let message = rejected(&twice);
        assert!(message.contains("appears twice"), "{message}");
        // Two machines started from one copied command line look the same.
        assert!(message.contains("its own --worker-id"), "{message}");

        // Two workers that drew identical arrival times are one bursty worker.
        let mut same_seed = pair();
        same_seed[1].effective_seed = same_seed[0].effective_seed;
        assert!(rejected(&same_seed).contains("same arrival times"));
        same_seed[0].arrival = ArrivalProcess::Fixed;
        same_seed[1].arrival = ArrivalProcess::Fixed;
        assert!(merge_reports(&same_seed, 0.9).is_ok());
    }

    #[test]
    fn write_audits_of_all_workers_are_merged() {
        let mut reports = pair();
        reports[0].stages[0].write_audit = Some(audit("a", &[15, 15]));
        reports[1].stages[0].write_audit = Some(audit("b", &[15, 15, 15]));
        let slow = reports[1].stages[0].write_audit.as_mut().unwrap();
        slow.drain_seconds = 4.0;
        slow.commit_window_seconds = 34.2;
        let merged = merge_reports(&reports, 0.9).unwrap();
        let a = merged.stages[0].write_audit.as_ref().unwrap();

        assert_eq!(a.counters_seeded, 5);
        assert_eq!(
            a.counters
                .iter()
                .map(|c| c.key.as_str())
                .collect::<Vec<_>>(),
            ["a:c0", "a:c1", "b:c0", "b:c1", "b:c2"]
        );
        assert_eq!(
            (a.sync_acked, a.queued_accepted, a.queued_succeeded),
            (50, 25, 25)
        );
        assert_eq!((a.expected_counter_sum, a.observed_counter_sum), (75, 75));
        assert_eq!(a.backlog_at_stage_end, 4);
        assert_eq!(a.drain_seconds, 4.0, "the slowest worker's drain");
        assert_eq!(a.commit_window_seconds, 34.2, "the longest worker's window");
        assert!((a.queued_commit_tps.unwrap() - 25.0 / 34.2).abs() < 1e-9);
        assert_eq!(a.queued_visibility_lag_ms.as_ref().unwrap().count, 20);
        assert_eq!(a.poll_gap_ms.as_ref().unwrap().count, 4);
        assert!(a.queued_commit_lag_ms.is_none());
        assert_eq!(a.retries.retry_attempts, 4);
        assert_eq!(a.retries.replayed_responses, 2);
        assert!(a.exact_match && a.within_unknown_bounds);
    }

    #[test]
    fn one_workers_failed_audit_fails_the_merged_audit() {
        let mut reports = pair();
        reports[0].stages[0].write_audit = Some(audit("a", &[15, 15]));
        // Worker b lost an increment on one counter and doubled one on another:
        // its sum still matches, and so does the sum over both workers.
        reports[1].stages[0].write_audit = Some(audit("b", &[14, 16]));
        let merged = merge_reports(&reports, 0.9).unwrap();
        let a = merged.stages[0].write_audit.as_ref().unwrap();
        assert_eq!(a.expected_counter_sum, a.observed_counter_sum);
        assert!(!a.exact_match);
        assert!(!a.within_unknown_bounds);
        let bad: Vec<&CounterAudit> = a.counters.iter().filter(|c| !c.within_bounds).collect();
        assert_eq!(bad.len(), 2);
        assert_eq!((bad[0].key.as_str(), bad[0].delta), ("b:c0", -1));
        assert_eq!((bad[1].key.as_str(), bad[1].delta), ("b:c1", 1));
    }

    #[test]
    fn a_missing_or_duplicated_audit_is_rejected() {
        let mut partial = pair();
        partial[0].stages[0].write_audit = Some(audit("a", &[15]));
        assert!(rejected(&partial).contains("have no write audit"));

        let mut duplicated = pair();
        duplicated[0].stages[0].write_audit = Some(audit("a", &[15]));
        duplicated[1].stages[0].write_audit = Some(audit("a", &[15]));
        assert!(rejected(&duplicated).contains("audited by two workers"));
    }

    #[test]
    fn markdown_shows_errors_and_the_audit() {
        let mut reports = pair();
        reports[0].stages[0].write_audit = Some(audit("a", &[15, 15]));
        reports[1].stages[0].write_audit = Some(audit("b", &[14, 16]));
        let text = render_markdown(&merge_reports(&reports, 0.9).unwrap());
        assert!(text.contains("2 worker(s)"));
        assert!(text.contains("| 1 | 200 | 200.0 | 199.3 | 5980 | 18 | 2 |"));
        assert!(text.contains("Error p50 (ms)"));
        assert!(text.contains("| false | false |"));
        // A stage of 18 failed requests has no p95 to show for them, only a median.
        assert!(text.contains("Visibility lag p50 (ms)"));
    }

    #[test]
    fn ladder_reports_round_trip_through_json() {
        let original = report("a", 1, vec![stage(0, T0, T30, Some(audit("a", &[15, 15])))]);
        let json = serde_json::to_string(&original).unwrap();
        let back: LadderReport = serde_json::from_str(&json).unwrap();
        assert_eq!(back.stages, original.stages);
        assert_eq!(back.run, original.run);
        assert!(json.contains("\"run\":{\"cli_version\""));
    }

    #[test]
    fn merge_combines_per_second_timelines_by_epoch_second() {
        let mut reports = pair();
        reports[0].stages[0].timeline = vec![
            SecondBucket {
                epoch_second: 1_700_000_001,
                completed_ok: 100,
                errors_total: 1,
                read_units_total: 250,
                ok_latency_ms: hist(1..=100),
                server_exec_ms: hist(1..=10),
                server_open_ms: None,
            },
            SecondBucket {
                epoch_second: 1_700_000_002,
                completed_ok: 80,
                errors_total: 0,
                read_units_total: 200,
                ok_latency_ms: hist(1..=80),
                server_exec_ms: hist(1..=10),
                server_open_ms: None,
            },
        ];
        reports[1].stages[0].timeline = vec![
            SecondBucket {
                epoch_second: 1_700_000_001,
                completed_ok: 120,
                errors_total: 2,
                read_units_total: 300,
                ok_latency_ms: hist(1..=120),
                server_exec_ms: hist(1..=10),
                server_open_ms: None,
            },
            SecondBucket {
                epoch_second: 1_700_000_003,
                completed_ok: 90,
                errors_total: 0,
                read_units_total: 225,
                ok_latency_ms: hist(1..=90),
                server_exec_ms: hist(1..=10),
                server_open_ms: None,
            },
        ];
        let merged = merge_reports(&reports, 0.9).unwrap();
        let tl = &merged.stages[0].timeline;
        assert_eq!(tl.len(), 3);
        assert_eq!(tl[0].epoch_second, 1_700_000_001);
        assert_eq!(tl[0].completed_ok, 220);
        assert_eq!(tl[0].errors_total, 3);
        assert_eq!(tl[0].read_units_total, 550);
        assert_eq!(tl[0].ok_latency_ms.as_ref().unwrap().count, 220);
        assert_eq!(tl[1].epoch_second, 1_700_000_002);
        assert_eq!(tl[1].completed_ok, 80);
        assert_eq!(tl[2].epoch_second, 1_700_000_003);
        assert_eq!(tl[2].completed_ok, 90);
    }

    #[test]
    fn merge_combines_auto_resized_bucket_histograms_across_scales() {
        let mut h_fast = Histogram::<u64>::new(2).unwrap();
        h_fast.record(500).unwrap();
        let mut h_slow = Histogram::<u64>::new(2).unwrap();
        h_slow.record(5_000_000).unwrap();

        let mut reports = pair();
        reports[0].stages[0].timeline = vec![SecondBucket {
            epoch_second: 1_700_000_010,
            completed_ok: 1,
            errors_total: 0,
            read_units_total: 2,
            ok_latency_ms: summarize_histogram(&h_fast),
            server_exec_ms: None,
            server_open_ms: None,
        }];
        reports[1].stages[0].timeline = vec![SecondBucket {
            epoch_second: 1_700_000_010,
            completed_ok: 1,
            errors_total: 0,
            read_units_total: 2,
            ok_latency_ms: summarize_histogram(&h_slow),
            server_exec_ms: None,
            server_open_ms: None,
        }];
        let merged = merge_reports(&reports, 0.9).unwrap();
        let ok = merged.stages[0].timeline[0].ok_latency_ms.as_ref().unwrap();
        assert_eq!(ok.count, 2);
        assert!(ok.min_ms < 1.0);
        assert!(ok.max_ms >= 4_900.0);
    }
}
