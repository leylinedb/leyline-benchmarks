use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result};
use base64::Engine as _;
use clap::Args;
use hdrhistogram::Histogram;
use hdrhistogram::serialization::Deserializer;

use crate::ladder::{HistogramSummary, LadderReport, StageReport, summarize_histogram};

#[derive(Args, Debug)]
pub struct ReportArgs {
    /// One or more ladder JSON files (e.g., from distributed workers) to merge and summarize.
    #[arg(long, required = true)]
    pub ladder_files: Vec<PathBuf>,

    /// Optional path to write the merged JSON ladder report.
    #[arg(long)]
    pub merged_out: Option<PathBuf>,
}

fn decode_hist(b64: &str) -> Result<Histogram<u64>> {
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64)?;
    let mut cursor = std::io::Cursor::new(bytes);
    Ok(Deserializer::new().deserialize(&mut cursor)?)
}

fn merge_hist_opt(
    items: impl Iterator<Item = Option<HistogramSummary>>,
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

pub fn run_report(args: ReportArgs) -> Result<()> {
    let mut reports: Vec<LadderReport> = Vec::with_capacity(args.ladder_files.len());
    for p in &args.ladder_files {
        let raw = std::fs::read_to_string(p)
            .with_context(|| format!("failed to read {}", p.display()))?;
        reports.push(serde_json::from_str(&raw)?);
    }

    let first = reports
        .first()
        .context("at least one ladder file is required")?;
    let stage_count = first.stages.len();

    let mut merged_stages = Vec::with_capacity(stage_count);
    for idx in 0..stage_count {
        let slice: Vec<&StageReport> = reports.iter().filter_map(|r| r.stages.get(idx)).collect();
        let offered_rate: f64 = slice.iter().map(|s| s.offered_rate).sum();
        let read_rate: f64 = slice.iter().map(|s| s.read_rate).sum();
        let sync_rate: f64 = slice.iter().map(|s| s.sync_rate).sum();
        let queued_rate: f64 = slice.iter().map(|s| s.queued_rate).sum();
        let offered: u64 = slice.iter().map(|s| s.offered).sum();
        let dropped_client_cap: u64 = slice.iter().map(|s| s.dropped_client_cap).sum();
        let completed_ok: u64 = slice.iter().map(|s| s.completed_ok).sum();
        let errors_total: u64 = slice.iter().map(|s| s.errors_total).sum();
        let achieved_ok_rps: f64 = slice.iter().map(|s| s.achieved_ok_rps).sum();
        let read_units_total: u64 = slice.iter().map(|s| s.read_units_total).sum();
        let mut error_counts = BTreeMap::new();
        for s in &slice {
            for (k, v) in &s.error_counts {
                *error_counts.entry(k.clone()).or_insert(0) += *v;
            }
        }

        merged_stages.push(StageReport {
            stage_index: idx,
            offered_rate,
            read_rate,
            sync_rate,
            queued_rate,
            stage_seconds: slice[0].stage_seconds,
            offered,
            dropped_client_cap,
            completed_ok,
            errors_total,
            achieved_ok_rps,
            error_counts,
            read_units_total,
            client_latency_ms: merge_hist_opt(slice.iter().map(|s| s.client_latency_ms.clone()))?,
            read_latency_ms: merge_hist_opt(slice.iter().map(|s| s.read_latency_ms.clone()))?,
            sync_write_latency_ms: merge_hist_opt(
                slice.iter().map(|s| s.sync_write_latency_ms.clone()),
            )?,
            queued_accept_latency_ms: merge_hist_opt(
                slice.iter().map(|s| s.queued_accept_latency_ms.clone()),
            )?,
            server_open_ms: merge_hist_opt(slice.iter().map(|s| s.server_open_ms.clone()))?,
            server_exec_ms: merge_hist_opt(slice.iter().map(|s| s.server_exec_ms.clone()))?,
            write_audit: if slice.len() == 1 {
                slice[0].write_audit.clone()
            } else {
                None
            },
        });
    }

    println!(
        "| Stage | Offered (req/s) | Achieved OK (req/s) | OK | Errors | Dropped | p50 (ms) | p95 (ms) | p99 (ms) |"
    );
    println!("|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for s in &merged_stages {
        let (p50, p95, p99) = match &s.client_latency_ms {
            Some(h) => (
                format!("{:.1}", h.p50_ms),
                format!("{:.1}", h.p95_ms),
                format!("{:.1}", h.p99_ms),
            ),
            None => ("-".to_string(), "-".to_string(), "-".to_string()),
        };
        println!(
            "| {} | {:.0} | {:.1} | {} | {} | {} | {} | {} | {} |",
            s.stage_index + 1,
            s.offered_rate,
            s.achieved_ok_rps,
            s.completed_ok,
            s.errors_total,
            s.dropped_client_cap,
            p50,
            p95,
            p99
        );
    }

    if let Some(out) = &args.merged_out {
        let merged_report = LadderReport {
            recorded_at_utc: first.recorded_at_utc.clone(),
            endpoint: first.endpoint.clone(),
            graph_id: first.graph_id.clone(),
            scale: first.scale.clone(),
            mode: first.mode,
            max_in_flight: reports.iter().map(|r| r.max_in_flight).sum(),
            stages: merged_stages,
        };
        crate::import::write_json_file(out, &serde_json::to_string_pretty(&merged_report)?)?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merges_hdr_histograms_exactly() {
        let mut h1 = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
        let mut h2 = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).unwrap();
        for v in 1..=100 {
            h1.record(v * 1000).unwrap();
        }
        for v in 101..=200 {
            h2.record(v * 1000).unwrap();
        }
        let s1 = summarize_histogram(&h1);
        let s2 = summarize_histogram(&h2);
        let merged = merge_hist_opt([s1, s2].into_iter()).unwrap().unwrap();
        assert_eq!(merged.count, 200);
        assert!((merged.p50_ms - 100.0).abs() <= 1.5);
        assert!((merged.p99_ms - 198.0).abs() <= 2.5);
    }
}
