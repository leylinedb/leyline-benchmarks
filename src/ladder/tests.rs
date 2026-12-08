use super::*;
use crate::client::service_error_detail;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};

fn conflict(reason: &str) -> ErrorDetail {
    service_error_detail(
        409,
        "ConflictException: try again",
        Some(reason.to_string()),
        None,
        None,
    )
}

fn ok_record(op: OpKind, counter: Option<usize>, client_us: u64) -> OpRecord {
    OpRecord {
        op,
        counter,
        completed_epoch_s: 1_700_000_000,
        client_us,
        dispatch_lag_us: 10,
        retries: 0,
        may_have_committed: false,
        outcome: OpOutcome::Ok {
            read_units: 2,
            server_exec_us: Some(500),
            server_open_us: None,
            generation: Some(7),
            replayed: false,
            write: op.is_write().then_some(if op == OpKind::QueuedWrite {
                WriteAck::Queued
            } else {
                WriteAck::Committed
            }),
        },
    }
}

fn err_record(op: OpKind, counter: Option<usize>, client_us: u64, detail: ErrorDetail) -> OpRecord {
    OpRecord {
        op,
        counter,
        completed_epoch_s: 1_700_000_000,
        client_us,
        dispatch_lag_us: 10,
        retries: 0,
        may_have_committed: write_outcome_unknown(&detail),
        outcome: OpOutcome::Err(detail),
    }
}

// --- throughput ---

#[test]
fn achieved_rate_never_exceeds_the_offered_rate() {
    for (rate, seconds) in [(25.0, 30u64), (100.0, 30), (7.5, 60), (1000.0, 10)] {
        let offered = arrival_offsets(rate, seconds, ArrivalProcess::Fixed, 1).len() as u64;
        assert_eq!(offered, (rate * seconds as f64).round() as u64);
        // Every offered request succeeded.
        let achieved = achieved_ok_rps(offered, seconds);
        assert!(achieved <= rate + 1e-9, "{achieved} > {rate}");
        assert!((achieved - rate).abs() < 1e-9);
    }
    // The divisor is the stage window, not the span of the send times: 3000
    // requests in a 30 s window are exactly 100 req/s.
    assert_eq!(achieved_ok_rps(3000, 30), 100.0);
    assert_eq!(achieved_ok_rps(1500, 30), 50.0);
    assert_eq!(achieved_ok_rps(0, 30), 0.0);
}

#[test]
fn queued_commit_rate_divides_by_the_whole_time_commits_were_seen() {
    // A 30 s stage whose last response came 20 s late, with nothing left to
    // drain: 3,000 commits took 50 s, not 30.
    assert_eq!(queued_commit_tps(3_000, 30.0 + 20.0 + 0.0), Some(60.0));
    // The same stage with a 10 s drain after the last response.
    assert_eq!(queued_commit_tps(3_000, 30.0 + 20.0 + 10.0), Some(50.0));
    assert_eq!(queued_commit_tps(0, 50.0), None);
    assert_eq!(queued_commit_tps(10, 0.0), None);
}

#[test]
fn a_poisson_stage_is_bounded_by_what_it_sent_not_by_its_nominal_rate() {
    let (rate, seconds) = (100.0, 30u64);
    let mut above_nominal = 0;
    for seed in 0..50 {
        let offered = arrival_offsets(rate, seconds, ArrivalProcess::Poisson, seed).len() as u64;
        let sent = offered_rps(offered, seconds);
        // Every request succeeded: the achieved rate is the sent rate.
        assert_eq!(achieved_ok_rps(offered, seconds), sent);
        // Some failed: it is below.
        assert!(achieved_ok_rps(offered - 10, seconds) < sent);
        if sent > rate {
            above_nominal += 1;
        }
    }
    // A Poisson count is above its mean in roughly half of all windows.
    assert!((10..=40).contains(&above_nominal), "{above_nominal}");
    assert_eq!(offered_rps(0, 0), 0.0);
}

// --- query cost ---

#[test]
fn read_stage_cost_is_the_request_charge_plus_its_read_units() {
    let mut agg = StageAggregate::new(0);
    // 600 point lookups at 2 read units, 400 hub counts at 52.
    for _ in 0..600 {
        agg.record(ok_record(OpKind::ReadPoint, None, 1_000));
    }
    for _ in 0..400 {
        let mut hub = ok_record(OpKind::ReadHub, None, 9_000);
        if let OpOutcome::Ok { read_units, .. } = &mut hub.outcome {
            *read_units = 52;
        }
        agg.record(hub);
    }
    let cost = StageCost::from_counts(
        agg.read_requests_ok,
        agg.read_units_from_reads,
        agg.write_requests_ok,
        agg.read_units_from_writes,
        0,
    );
    assert_eq!((cost.read_requests_ok, cost.write_requests_ok), (1000, 0));
    assert_eq!(cost.read_units_from_reads, 600 * 2 + 400 * 52);
    assert_eq!(cost.avg_read_units_per_read, Some(22.0));
    // $3.00 a million requests plus 22 read units each at $0.04 a million.
    let per_million = cost.estimated_query_cost_per_million_usd.unwrap();
    assert!((per_million - 3.88).abs() < 1e-9, "{per_million}");
    assert_eq!(cost.estimated_read_cost_per_million_usd, Some(per_million));
    assert_eq!(cost.estimated_write_cost_per_million_usd, None);
    assert!((cost.estimated_customer_read_usd - 0.00388).abs() < 1e-12);
}

#[test]
fn mixed_stage_cost_prices_writes_at_the_write_rate() {
    let mut agg = StageAggregate::new(1);
    for _ in 0..300 {
        agg.record(ok_record(OpKind::ReadPoint, None, 1_000));
    }
    for _ in 0..60 {
        agg.record(ok_record(OpKind::SyncWrite, Some(0), 5_000));
    }
    for _ in 0..40 {
        agg.record(ok_record(OpKind::QueuedWrite, Some(0), 2_000));
    }
    // A failed request is billed nothing here and is not a request to average over.
    agg.record(err_record(
        OpKind::SyncWrite,
        Some(0),
        1_000,
        service_error_detail(429, "x", None, None, None),
    ));
    assert_eq!((agg.read_requests_ok, agg.write_requests_ok), (300, 100));
    assert_eq!(agg.read_units_from_writes, 200);
    let cost = StageCost::from_counts(
        agg.read_requests_ok,
        agg.read_units_from_reads,
        agg.write_requests_ok,
        agg.read_units_from_writes,
        100 * WRITE_UNITS_PER_INCREMENT,
    );
    // Writes: $10 a million requests, $1 a million write units, 2 read units each.
    let write = cost.estimated_write_cost_per_million_usd.unwrap();
    assert!((write - 11.08).abs() < 1e-9, "{write}");
    let read = cost.estimated_read_cost_per_million_usd.unwrap();
    assert!((read - 3.08).abs() < 1e-9, "{read}");
    // Three reads to each write.
    let blended = cost.estimated_query_cost_per_million_usd.unwrap();
    assert!(
        (blended - (3.0 * 3.08 + 11.08) / 4.0).abs() < 1e-9,
        "{blended}"
    );

    let doubled = StageCost::merged([&cost, &cost].into_iter());
    assert_eq!(doubled.read_requests_ok, 600);
    assert_eq!(
        doubled.estimated_query_cost_per_million_usd,
        cost.estimated_query_cost_per_million_usd
    );
    assert!(
        (doubled.estimated_customer_write_usd - 2.0 * cost.estimated_customer_write_usd).abs()
            < 1e-12
    );
    assert_eq!(
        StageCost::from_counts(0, 0, 0, 0, 0).estimated_query_cost_per_million_usd,
        None
    );
}

// --- arrivals ---

#[test]
fn fixed_arrivals_are_evenly_spaced_inside_the_window() {
    let offsets = arrival_offsets(4.0, 2, ArrivalProcess::Fixed, 9);
    let secs: Vec<f64> = offsets.iter().map(Duration::as_secs_f64).collect();
    assert_eq!(secs, vec![0.0, 0.25, 0.5, 0.75, 1.0, 1.25, 1.5, 1.75]);
}

#[test]
fn poisson_arrivals_are_seeded_exponential_gaps() {
    let rate = 200.0;
    let seconds = 60;
    let offsets = arrival_offsets(rate, seconds, ArrivalProcess::Poisson, 42);
    assert_eq!(
        offsets,
        arrival_offsets(rate, seconds, ArrivalProcess::Poisson, 42)
    );
    assert_ne!(
        offsets,
        arrival_offsets(rate, seconds, ArrivalProcess::Poisson, 43)
    );

    // Count is Poisson(12000): within a few standard deviations (110) of the mean.
    let n = offsets.len() as f64;
    assert!((n - 12_000.0).abs() < 550.0, "{n} arrivals");
    assert!(offsets.windows(2).all(|w| w[0] <= w[1]));
    assert!(offsets.last().unwrap().as_secs_f64() < seconds as f64);

    // Gaps: mean 1/rate, and for an exponential the standard deviation equals the mean.
    let gaps: Vec<f64> = offsets
        .windows(2)
        .map(|w| (w[1] - w[0]).as_secs_f64())
        .collect();
    let mean = gaps.iter().sum::<f64>() / gaps.len() as f64;
    let var = gaps.iter().map(|g| (g - mean).powi(2)).sum::<f64>() / gaps.len() as f64;
    assert!((mean - 1.0 / rate).abs() < 0.0003, "mean gap {mean}");
    let cv = var.sqrt() / mean;
    assert!((cv - 1.0).abs() < 0.05, "coefficient of variation {cv}");
    // Fixed pacing has no gap shorter than 1/rate; a Poisson stream has many (1 - 1/e).
    let short = gaps.iter().filter(|g| **g < 1.0 / rate).count() as f64 / gaps.len() as f64;
    assert!(
        (short - 0.632).abs() < 0.03,
        "{short} of gaps below the mean"
    );
}

#[test]
fn workers_sharing_a_seed_do_not_share_arrival_times() {
    assert_eq!(effective_seed(42, None), 42);
    let a = effective_seed(42, Some("worker-a"));
    let b = effective_seed(42, Some("worker-b"));
    assert_ne!(a, b);
    assert_eq!(a, effective_seed(42, Some("worker-a")), "repeatable");
    assert_ne!(
        arrival_offsets(50.0, 10, ArrivalProcess::Poisson, a),
        arrival_offsets(50.0, 10, ArrivalProcess::Poisson, b)
    );
}

#[test]
fn degenerate_rates_offer_nothing() {
    assert!(arrival_offsets(0.0, 30, ArrivalProcess::Poisson, 1).is_empty());
    assert!(arrival_offsets(10.0, 0, ArrivalProcess::Fixed, 1).is_empty());
    for process in [ArrivalProcess::Poisson, ArrivalProcess::Fixed] {
        for rate in [f64::NAN, f64::INFINITY, -5.0] {
            assert!(arrival_offsets(rate, 30, process, 1).is_empty(), "{rate}");
        }
    }
}

#[test]
fn rates_that_are_not_numbers_are_refused_before_the_run() {
    assert!(validate_stage_rates(&[(100.0, 0.0, 0.0), (0.0, 5.0, 2.5)]).is_ok());
    // `--rates nan` and `--rates inf` parse as floats.
    let parsed: f64 = "nan".parse().unwrap();
    for bad in [parsed, f64::INFINITY, -1.0] {
        let err = validate_stage_rates(&[(50.0, 0.0, 0.0), (bad, 0.0, 0.0)]).unwrap_err();
        assert!(err.to_string().starts_with("stage 2:"), "{err}");
        assert!(validate_stage_rates(&[(10.0, bad, 0.0)]).is_err());
    }
    let zero = validate_stage_rates(&[(0.0, 0.0, 0.0)]).unwrap_err();
    assert!(zero.to_string().contains("zero total rate"), "{zero}");
    assert!(validate_stage_rates(&[]).is_err());
}

// --- survivorship ---

#[test]
fn failed_requests_keep_their_latency() {
    let mut agg = StageAggregate::new(0);
    for _ in 0..90 {
        agg.record(ok_record(OpKind::ReadPoint, None, 20_000));
    }
    let timeout = ErrorDetail {
        label: "transport_timeout".to_string(),
        ..ErrorDetail::default()
    };
    for _ in 0..10 {
        agg.record(err_record(
            OpKind::ReadHop1,
            None,
            30_000_000,
            timeout.clone(),
        ));
    }
    assert_eq!((agg.completed_ok, agg.errors_total), (90, 10));

    let ok = summarize_histogram(&agg.ok_us).unwrap();
    let failed = summarize_histogram(&agg.error_us).unwrap();
    let all = summarize_histogram(&agg.all_us).unwrap();
    assert_eq!((ok.count, failed.count, all.count), (90, 10, 100));
    // Looking at successes alone, the stage looks fast.
    assert!(ok.max_ms < 25.0);
    // The failures took 30 s each, and the all-request view shows it.
    assert!(failed.min_ms > 29_000.0);
    assert!(all.p99_ms.unwrap() > 29_000.0);
    assert!(all.p50_ms < 25.0);
    assert_eq!(agg.error_counts["transport_timeout"], 10);
    assert_eq!(agg.read_requests_ok, 90);
    assert_eq!(agg.read_units_from_reads, 180);
}

#[test]
fn small_histograms_report_no_tail_percentiles() {
    let mut h = new_histogram();
    for v in 1..=19u64 {
        h.record(v * 1000).unwrap();
    }
    let s = summarize_histogram(&h).unwrap();
    assert!(s.p90_ms.is_some());
    assert_eq!(s.p95_ms, None);
    assert_eq!(s.p99_ms, None);
    h.record(20_000).unwrap();
    let s = summarize_histogram(&h).unwrap();
    assert!(s.p95_ms.unwrap() < s.max_ms);
    assert_eq!(s.p99_ms, None);
    assert!(summarize_histogram(&new_histogram()).is_none());
}

// --- queued write lag ---

/// When each fake write was accepted, by write id.
type AcceptTimes = Arc<Mutex<BTreeMap<String, Instant>>>;

/// A fake writer: every queued write commits `commit_after` after it was accepted.
fn committing_after(
    commit_after: Duration,
) -> (
    AcceptTimes,
    impl Fn(String) -> std::future::Ready<Observed> + Clone + Send + Sync + 'static,
) {
    let accepted: AcceptTimes = Arc::default();
    let seen = accepted.clone();
    let status = move |write_id: String| {
        let at = seen.lock().unwrap().get(&write_id).copied();
        std::future::ready(match at {
            Some(at) if at.elapsed() >= commit_after => Observed::Succeeded {
                generation: Some(5),
                usage: Some((2, 1)),
            },
            _ => Observed::Pending,
        })
    };
    (accepted, status)
}

// The clock of these tests is paused: sleeps advance it instantly and by
// exactly their length, so the lags below do not depend on the machine.
#[tokio::test(start_paused = true)]
async fn visibility_lag_is_the_commit_delay_not_the_rest_of_the_stage() {
    // A stage of 1.2 s; every write commits 60 ms after acceptance.
    let (accepted, status) = committing_after(Duration::from_millis(60));
    let (tx, rx) = mpsc::unbounded_channel();
    let stage_ended = Arc::new(OnceLock::new());
    let poller = tokio::spawn(poll_queued_writes(
        rx,
        status,
        2,
        Duration::from_millis(20),
        8,
        Duration::from_secs(5),
        Arc::clone(&stage_ended),
    ));

    let stage = Instant::now();
    for i in 0..20 {
        let write_id = format!("w{i}");
        let now = Instant::now();
        accepted.lock().unwrap().insert(write_id.clone(), now);
        tx.send(QueuedAccept {
            write_id,
            accepted_at: now,
            counter: i % 2,
        })
        .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // The stage keeps running long after the last write committed.
    tokio::time::sleep(Duration::from_millis(800)).await;
    let stage_len = stage.elapsed();
    let _ = stage_ended.set(Instant::now());
    drop(tx);
    let out = poller.await.unwrap();

    assert_eq!(out.succeeded, vec![10, 10]);
    assert_eq!(out.still_pending, vec![0, 0]);
    assert_eq!(out.max_generation, 5);
    // GetWrite reported two read units and one write unit a write.
    assert_eq!(
        (out.read_units, out.write_units, out.usage_reported),
        (40, 20, 20)
    );
    let lag = summarize_histogram(&out.visibility_lag_us).unwrap();
    assert_eq!(lag.count, 20);
    // Each lag is the 60 ms commit delay plus at most a poll gap or two.
    assert!(lag.min_ms >= 59.0, "min lag {} ms", lag.min_ms);
    assert!(lag.max_ms < 400.0, "max lag {} ms", lag.max_ms);
    // Awaiting the whole stage first would have recorded most of its length.
    assert!(lag.max_ms < stage_len.as_secs_f64() * 1000.0 / 2.0);
    // Nothing was left to drain.
    assert_eq!(out.backlog_at_stage_end, 0);
    assert_eq!(out.drain_seconds, 0.0);
}

#[tokio::test(start_paused = true)]
async fn drain_seconds_times_only_the_backlog_after_the_stage() {
    let (accepted, status) = committing_after(Duration::from_millis(300));
    let (tx, rx) = mpsc::unbounded_channel();
    let now = Instant::now();
    for i in 0..4 {
        let write_id = format!("w{i}");
        accepted.lock().unwrap().insert(write_id.clone(), now);
        tx.send(QueuedAccept {
            write_id,
            accepted_at: now,
            counter: 0,
        })
        .unwrap();
    }
    // The stage ends at once, with all four writes still uncommitted.
    let stage_ended = Arc::new(OnceLock::new());
    let _ = stage_ended.set(Instant::now());
    drop(tx);
    let out = poll_queued_writes(
        rx,
        status,
        1,
        Duration::from_millis(20),
        4,
        Duration::from_secs(5),
        stage_ended,
    )
    .await;
    assert_eq!(out.backlog_at_stage_end, 4);
    assert_eq!(out.succeeded, vec![4]);
    assert!(
        out.drain_seconds >= 0.25 && out.drain_seconds < 2.0,
        "{}",
        out.drain_seconds
    );
    let gaps = summarize_histogram(&out.poll_gap_us).unwrap();
    assert!(gaps.min_ms >= 15.0, "polls are paced: {} ms", gaps.min_ms);
}

#[tokio::test(start_paused = true)]
async fn pending_and_rejected_writes_are_counted_per_counter() {
    let (tx, rx) = mpsc::unbounded_channel();
    for (i, write_id) in ["stuck", "rejected", "stuck2"].into_iter().enumerate() {
        tx.send(QueuedAccept {
            write_id: write_id.to_string(),
            accepted_at: Instant::now(),
            counter: i,
        })
        .unwrap();
    }
    let stage_ended = Arc::new(OnceLock::new());
    let _ = stage_ended.set(Instant::now());
    drop(tx);
    let status = |write_id: String| {
        std::future::ready(if write_id == "rejected" {
            Observed::Rejected {
                reason: Some("statementRefused".to_string()),
            }
        } else {
            Observed::Pending
        })
    };
    let out = poll_queued_writes(
        rx,
        status,
        3,
        Duration::from_millis(10),
        2,
        Duration::from_millis(80),
        stage_ended,
    )
    .await;
    assert_eq!(out.still_pending, vec![1, 0, 1]);
    assert_eq!(out.rejected, 1);
    assert_eq!(out.rejection_reasons["statementRefused"], 1);
    assert_eq!(out.succeeded, vec![0, 0, 0]);
    assert!(out.drain_seconds >= 0.08);
}

#[tokio::test(start_paused = true)]
async fn drain_seconds_anchors_at_stage_end_when_poll_cycle_spans_it() {
    let (tx, rx) = mpsc::unbounded_channel();
    let stage_ended = Arc::new(OnceLock::new());
    tx.send(QueuedAccept {
        write_id: "w0".to_string(),
        accepted_at: Instant::now(),
        counter: 0,
    })
    .unwrap();
    // Single slow GetWrite takes 350 ms; stage ends at 100 ms while that poll
    // is already in flight.
    let status = |_write_id: String| async {
        tokio::time::sleep(Duration::from_millis(350)).await;
        Observed::Succeeded {
            generation: Some(2),
            usage: None,
        }
    };
    let poller = tokio::spawn(poll_queued_writes(
        rx,
        status,
        1,
        Duration::from_millis(20),
        4,
        Duration::from_secs(5),
        Arc::clone(&stage_ended),
    ));

    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = stage_ended.set(Instant::now());
    drop(tx);

    let out = poller.await.unwrap();
    assert_eq!(out.succeeded, vec![1]);
    assert_eq!(out.backlog_at_stage_end, 1);
    assert!(
        (out.drain_seconds - 0.25).abs() < 0.02,
        "expected ~0.25 s drain past stage end, got {}",
        out.drain_seconds
    );
}

#[tokio::test(start_paused = true)]
async fn poll_cycle_stops_dispatching_after_drain_timeout_and_keeps_unpolled_pending() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (tx, rx) = mpsc::unbounded_channel();
    let stage_ended = Arc::new(OnceLock::new());
    let now = Instant::now();
    for counter in 0..3 {
        tx.send(QueuedAccept {
            write_id: format!("w{counter}"),
            accepted_at: now,
            counter,
        })
        .unwrap();
    }
    let _ = stage_ended.set(now);
    drop(tx);

    // With concurrency=1 and 200 ms per GetWrite, w0 is dispatched at t=0,
    // w1 blocks on the semaphore until t=200 ms, and w2 sees elapsed >= 100 ms
    // before acquiring a permit, so w2 is put back into `pending` unpolled.
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&calls);
    let status = move |_write_id: String| {
        let calls = Arc::clone(&calls_ref);
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(200)).await;
            Observed::Pending
        }
    };

    let out = poll_queued_writes(
        rx,
        status,
        3,
        Duration::from_millis(10),
        1,
        Duration::from_millis(100),
        stage_ended,
    )
    .await;

    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(out.still_pending, vec![1, 1, 1]);
    assert!(out.drain_seconds >= 0.1);
}

#[test]
fn default_poll_concurrency_supports_high_rate_drain() {
    use clap::Parser;
    #[derive(Parser)]
    struct Wrapper {
        #[command(flatten)]
        ladder: LadderArgs,
    }
    let parsed = Wrapper::try_parse_from(["bench", "--keys", "keys.json"]).unwrap();
    assert_eq!(parsed.ladder.poll_concurrency, 128);
}

// --- per-counter audit ---

#[test]
fn audit_catches_errors_that_cancel_in_the_sum() {
    let keys: Vec<String> = (0..3).map(|i| format!("c{i}")).collect();
    // Counter 0 lost an increment; counter 1 applied one twice.
    let audit = audit_counters(&keys, &[10, 10, 10], &[5, 5, 5], &[0, 0, 0], &[14, 16, 15]);
    let expected: u64 = audit.iter().map(|c| c.expected).sum();
    let observed: u64 = audit.iter().map(|c| c.observed).sum();
    assert_eq!(expected, observed, "one aggregate sum sees nothing wrong");
    assert_eq!(
        audit.iter().map(|c| c.delta).collect::<Vec<_>>(),
        vec![-1, 1, 0]
    );
    assert_eq!(
        audit.iter().map(|c| c.within_bounds).collect::<Vec<_>>(),
        vec![false, false, true]
    );
    assert!(!audit.iter().all(|c| c.delta == 0));
}

#[test]
fn audit_bounds_follow_unknown_outcomes() {
    let keys = vec!["c0".to_string(), "c1".to_string()];
    // Counter 0 had two requests time out; one of them had committed.
    let audit = audit_counters(&keys, &[10, 4], &[0, 0], &[2, 0], &[11, 4]);
    assert!(audit[0].within_bounds);
    assert_eq!(audit[0].delta, 1);
    assert_eq!(audit[0].unknown_outcomes, 2);
    assert!(audit[1].within_bounds && audit[1].delta == 0);
    // More than the unknown outcomes allow is a duplicate; less than acknowledged is a loss.
    assert!(!audit_counters(&keys, &[10, 4], &[0, 0], &[2, 0], &[13, 4])[0].within_bounds);
    assert!(!audit_counters(&keys, &[10, 4], &[0, 0], &[2, 0], &[9, 4])[0].within_bounds);
}

#[test]
fn aggregate_tracks_writes_per_counter() {
    let mut agg = StageAggregate::new(2);
    agg.record(ok_record(OpKind::SyncWrite, Some(0), 1000));
    agg.record(ok_record(OpKind::SyncWrite, Some(1), 1000));
    agg.record(ok_record(OpKind::SyncWrite, Some(1), 1000));
    agg.record(ok_record(OpKind::QueuedWrite, Some(0), 1000));
    // A 400 was not applied; a 503 and a timeout might have been.
    let refused = service_error_detail(400, "ValidationException: no", None, None, None);
    let unavailable = service_error_detail(503, "unavailable", None, None, None);
    agg.record(err_record(OpKind::SyncWrite, Some(0), 1000, refused));
    agg.record(err_record(OpKind::SyncWrite, Some(1), 1000, unavailable));
    agg.record(err_record(
        OpKind::QueuedWrite,
        Some(0),
        1000,
        ErrorDetail {
            label: "transport_timeout".to_string(),
            ..ErrorDetail::default()
        },
    ));
    assert_eq!(agg.sync_acked, vec![1, 2]);
    assert_eq!(agg.queued_accepted, vec![1, 0]);
    assert_eq!(agg.unknown, vec![1, 1]);
    assert_eq!(agg.max_generation, 7);
    assert_eq!(agg.read_requests_ok, 0);
}

// --- idempotent retry ---

#[test]
fn only_temporary_conflicts_are_retried_under_the_same_token() {
    assert!(retry_same_token(&conflict("materializationPending")));
    assert!(retry_same_token(&conflict("concurrentModification")));
    assert!(retry_same_token(&conflict("writeOutcomeUnknown")));
    // A final refusal spends the token: retrying it cannot succeed.
    assert!(!retry_same_token(&conflict("writeConflict")));
    assert!(!retry_same_token(&conflict("processingExhausted")));
    assert!(!retry_same_token(&service_error_detail(
        429, "x", None, None, None
    )));
    assert!(!retry_same_token(&service_error_detail(
        400,
        "x",
        Some("materializationPending".to_string()),
        None,
        None
    )));

    assert!(!write_outcome_unknown(&conflict("materializationPending")));
    assert!(write_outcome_unknown(&conflict("writeOutcomeUnknown")));
    assert!(!write_outcome_unknown(&service_error_detail(
        429, "x", None, None, None
    )));
    assert!(write_outcome_unknown(&service_error_detail(
        500, "x", None, None, None
    )));
}

#[tokio::test(start_paused = true)]
async fn materialization_pending_is_retried_with_the_same_client_token() {
    let tokens: Arc<Mutex<Vec<String>>> = Arc::default();
    let calls = Arc::new(AtomicU32::new(0));
    let send = {
        let tokens = tokens.clone();
        let calls = calls.clone();
        move |token: String| {
            tokens.lock().unwrap().push(token);
            let attempt = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if attempt < 2 {
                    Err(conflict("materializationPending"))
                } else {
                    Ok("committed")
                }
            }
        }
    };
    let sent = send_with_idempotent_retry("token-1", 3, send).await;
    assert_eq!(sent.result.unwrap(), "committed");
    assert_eq!(sent.retries, 2);
    assert!(!sent.may_have_committed);
    assert_eq!(*tokens.lock().unwrap(), vec!["token-1"; 3]);
}

#[tokio::test(start_paused = true)]
async fn retries_stop_at_the_limit_and_final_refusals_are_not_retried() {
    let calls = Arc::new(AtomicU32::new(0));
    let always_pending = {
        let calls = calls.clone();
        move |_token: String| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Err::<(), _>(conflict("materializationPending")) }
        }
    };
    let sent = send_with_idempotent_retry("t", 1, always_pending).await;
    assert_eq!(
        sent.result.unwrap_err().reason.as_deref(),
        Some("materializationPending")
    );
    assert_eq!(sent.retries, 1);
    // Refused before it was applied, every time: nothing is in doubt.
    assert!(!sent.may_have_committed);
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let calls = Arc::new(AtomicU32::new(0));
    let spent = {
        let calls = calls.clone();
        move |_token: String| {
            calls.fetch_add(1, Ordering::SeqCst);
            async { Err::<(), _>(conflict("writeConflict")) }
        }
    };
    let sent = send_with_idempotent_retry("t", 3, spent).await;
    assert_eq!(sent.retries, 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

/// A send whose attempts answer with these 409 reasons in turn; `None` is success.
fn answering(
    reasons: &'static [Option<&'static str>],
) -> impl FnMut(String) -> std::future::Ready<Result<(), ErrorDetail>> {
    let mut attempt = 0;
    move |_token: String| {
        let answer = reasons[attempt.min(reasons.len() - 1)];
        attempt += 1;
        std::future::ready(match answer {
            None => Ok(()),
            Some(reason) => Err(conflict(reason)),
        })
    }
}

#[tokio::test(start_paused = true)]
async fn a_write_in_doubt_stays_in_doubt_when_its_retry_is_refused() {
    // The first attempt may have committed; the retry of the same token is
    // then refused for good. The increment may be in the graph.
    let sent = send_with_idempotent_retry(
        "t",
        3,
        answering(&[Some("writeOutcomeUnknown"), Some("writeConflict")]),
    )
    .await;
    assert_eq!(sent.retries, 1);
    let last = sent.result.as_ref().unwrap_err();
    assert_eq!(last.reason.as_deref(), Some("writeConflict"));
    assert!(
        !write_outcome_unknown(last),
        "the last error alone is definite"
    );
    assert!(sent.may_have_committed);

    // The aggregator widens that counter's range, so the audit accepts the
    // one increment more than was acknowledged.
    let mut agg = StageAggregate::new(2);
    let mut rec = err_record(
        OpKind::SyncWrite,
        Some(1),
        300_000,
        conflict("writeConflict"),
    );
    rec.retries = sent.retries;
    rec.may_have_committed = sent.may_have_committed;
    agg.record(rec);
    assert_eq!(agg.unknown, vec![0, 1]);
    let keys = vec!["c0".to_string(), "c1".to_string()];
    let audit = audit_counters(&keys, &[5, 5], &[0, 0], &agg.unknown, &[5, 6]);
    assert!(audit.iter().all(|c| c.within_bounds));

    // A retry that succeeds settles it: the write is acknowledged, not in doubt.
    let sent =
        send_with_idempotent_retry("t", 3, answering(&[Some("writeOutcomeUnknown"), None])).await;
    assert!(sent.result.is_ok());
    assert!(!sent.may_have_committed);

    // A temporary refusal followed by a definite one was never applied.
    let sent = send_with_idempotent_retry(
        "t",
        3,
        answering(&[Some("materializationPending"), Some("writeConflict")]),
    )
    .await;
    assert!(sent.result.is_err());
    assert!(!sent.may_have_committed);
}

#[test]
fn retry_counts_are_kept_apart_from_request_counts() {
    let mut agg = StageAggregate::new(1);
    let mut retried = ok_record(OpKind::SyncWrite, Some(0), 400_000);
    retried.retries = 2;
    if let OpOutcome::Ok { replayed, .. } = &mut retried.outcome {
        *replayed = true;
    }
    agg.record(retried);
    agg.record(ok_record(OpKind::SyncWrite, Some(0), 20_000));
    let mut exhausted = err_record(
        OpKind::SyncWrite,
        Some(0),
        900_000,
        conflict("materializationPending"),
    );
    exhausted.retries = 3;
    agg.record(exhausted);

    // Three requests, one acknowledged increment each for the two that succeeded.
    assert_eq!(agg.completed_ok, 2);
    assert_eq!(agg.sync_acked, vec![2]);
    assert_eq!(
        agg.retries,
        RetryCounts {
            requests_retried: 2,
            retry_attempts: 5,
            retried_ok: 1,
            retries_exhausted: 1,
            replayed_responses: 1,
        }
    );
    assert_eq!(
        agg.unknown,
        vec![0],
        "a pending materialization applied nothing"
    );
    assert_eq!(agg.error_counts["http_409:materializationPending"], 1);
}

#[test]
fn retry_delay_honours_retry_after_and_backs_off() {
    let mut detail = conflict("materializationPending");
    assert_eq!(retry_delay(&detail, 0), Duration::from_millis(100));
    assert_eq!(retry_delay(&detail, 2), Duration::from_millis(400));
    assert_eq!(retry_delay(&detail, 30), Duration::from_millis(2_000));
    detail.retry_after_seconds = Some(1);
    assert_eq!(retry_delay(&detail, 0), Duration::from_secs(1));
    detail.retry_after_seconds = Some(600);
    assert_eq!(retry_delay(&detail, 0), Duration::from_secs(5));
}

#[test]
fn per_second_timeline_buckets_group_outcomes_by_utc_second() {
    let mut agg = StageAggregate::new(0);
    let mut r1 = ok_record(OpKind::ReadPoint, None, 10_000);
    r1.completed_epoch_s = 1_700_000_001;
    let mut r2 = ok_record(OpKind::ReadHop1, None, 30_000);
    r2.completed_epoch_s = 1_700_000_001;
    let mut r3 = err_record(
        OpKind::ReadHub,
        None,
        50_000,
        conflict("materializationPending"),
    );
    r3.completed_epoch_s = 1_700_000_002;
    agg.record(r1);
    agg.record(r2);
    agg.record(r3);

    let timeline: Vec<SecondBucket> = agg
        .buckets
        .iter()
        .map(|(&sec, b)| b.summarize(sec))
        .collect();
    assert_eq!(timeline.len(), 2);
    assert_eq!(timeline[0].epoch_second, 1_700_000_001);
    assert_eq!(timeline[0].completed_ok, 2);
    assert_eq!(timeline[0].errors_total, 0);
    assert_eq!(timeline[0].read_units_total, 4);
    assert_eq!(timeline[0].ok_latency_ms.as_ref().unwrap().count, 2);
    assert_eq!(timeline[1].epoch_second, 1_700_000_002);
    assert_eq!(timeline[1].completed_ok, 0);
    assert_eq!(timeline[1].errors_total, 1);
    assert!(timeline[1].ok_latency_ms.is_none());
}
