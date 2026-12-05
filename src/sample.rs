//! Choosing the keys the latency and throughput runs read.
//!
//! `MATCH (p:Person) RETURN p.key LIMIT n` returns the first `n` keys in key
//! order: one or two neighbouring index blocks, which a benchmark then reads
//! over and over. Keys here come from the whole keyspace instead: a uniform
//! reservoir sample of the source CSVs when `--data-dir` is given, otherwise
//! an equal share from every key-prefix stratum.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use leylinedb::{ExecuteQueryInput, LeylineClient, QueryParameters, ResultRow, ResultValue};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use tokio::sync::Semaphore;

use crate::client::{ConnectionConfig, call_failed};
use crate::import::write_json_file;
use crate::jobs::{first_job_rows, run_query_job};
use crate::meta::RunMetadata;
use crate::queries::{SampledKeys, SamplingProvenance, TagDegree, params_one, str_param};
use crate::snb::{
    DEFAULT_SNAPSHOT_AT, SnapshotCutoff, reservoir_sample_ids, resolve_local_dataset,
};

#[derive(Clone, Copy, Debug, ValueEnum, PartialEq, Eq)]
pub enum HotTagMethod {
    /// Rank every tag by degree in one aggregation, as a query job when the
    /// interactive query is refused. Exact.
    Global,
    /// Count the degree of a stratified sample of tags. Approximate.
    Probe,
}

#[derive(Args, Debug)]
pub struct SampleArgs {
    /// Graph ID to sample keys from.
    #[arg(long)]
    pub graph_id: String,

    /// Scale label (e.g., sf1, sf10, sf100).
    #[arg(long)]
    pub scale: String,

    /// Number of Person keys to sample.
    #[arg(long, default_value_t = 1000)]
    pub persons: usize,

    /// Number of Tag keys to sample.
    #[arg(long, default_value_t = 200)]
    pub tags: usize,

    /// Number of Forum keys to sample.
    #[arg(long, default_value_t = 200)]
    pub forums: usize,

    /// The dataset directory the graph was imported from (`--local-dir`, or the
    /// output of `prepare`). Keys are then a uniform reservoir sample of its CSVs.
    #[arg(long)]
    pub data_dir: Option<PathBuf>,

    /// For a raw-mode `--data-dir`: the snapshot instant the import used.
    #[arg(long, default_value = DEFAULT_SNAPSHOT_AT)]
    pub snapshot_at: String,

    /// Without `--data-dir`: leading id digits that define a key-prefix stratum
    /// (2 gives 90 strata, `Person:10` to `Person:99`).
    #[arg(long, default_value_t = 2, value_parser = clap::value_parser!(u32).range(1..=3))]
    pub strata_digits: u32,

    /// Seed for sampling and for the order keys are saved in.
    #[arg(long, default_value_t = 42)]
    pub seed: u64,

    /// Number of hot tags to keep, ranked by incoming hasTag degree.
    #[arg(long, default_value_t = 10)]
    pub hot_tags: usize,

    /// How hot tags are found.
    #[arg(long, value_enum, default_value_t = HotTagMethod::Global)]
    pub hot_tag_method: HotTagMethod,

    /// Seconds to wait for the global hot-tag query job before probing instead.
    #[arg(long, default_value_t = 1800)]
    pub hot_tag_timeout_seconds: u64,

    /// Person pairs two knows hops apart to find for the common-neighbours shape.
    #[arg(long, default_value_t = 50)]
    pub pairs: usize,

    /// Output path for sampled keys JSON.
    #[arg(long)]
    pub out: PathBuf,
}

const QUERY_CONCURRENCY: usize = 8;

async fn query_rows(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    cypher: &str,
    params: Option<QueryParameters>,
) -> Result<Vec<ResultRow>> {
    let mut builder = ExecuteQueryInput::builder()
        .organization_id(org_id.to_string())
        .graph_id(graph_id.to_string())
        .query(cypher.to_string());
    if let Some(params) = params {
        builder = builder.parameters(params);
    }
    let out = client
        .execute_query(builder.build()?)
        .await
        .map_err(|err| call_failed("sample query", &err))
        .with_context(|| format!("statement: {cypher}"))?;
    Ok(out.rows)
}

fn first_string(row: &ResultRow) -> Option<String> {
    match row.first() {
        Some(Some(ResultValue::String(s))) => Some(s.clone()),
        Some(Some(ResultValue::Node(n))) => Some(n.key.clone()),
        _ => None,
    }
}

fn key_and_count(row: &ResultRow) -> Option<TagDegree> {
    match (row.first(), row.get(1)) {
        (Some(Some(ResultValue::String(key))), Some(Some(ResultValue::Integer(degree)))) => {
            Some(TagDegree {
                key: key.clone(),
                degree: *degree,
            })
        }
        _ => None,
    }
}

/// The key prefixes that split a label's keyspace by the leading digits of the id.
pub fn key_prefix_strata(label: &str, digits: u32) -> Vec<String> {
    let low = 10u32.pow(digits - 1);
    let high = 10u32.pow(digits);
    let mut strata: Vec<String> = (low..high).map(|n| format!("{label}:{n}")).collect();
    if digits == 1 {
        // An id of 0 has no non-zero leading digit.
        strata.insert(0, format!("{label}:0"));
    }
    strata
}

/// Take keys from every stratum in turn until `want` are chosen, then put them
/// in a seeded random order, so any prefix of the result is spread over the
/// keyspace as well.
pub fn merge_strata(strata: Vec<Vec<String>>, want: usize, seed: u64) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut merged = Vec::with_capacity(want);
    let deepest = strata.iter().map(Vec::len).max().unwrap_or(0);
    'fill: for depth in 0..deepest {
        for stratum in &strata {
            if let Some(key) = stratum.get(depth)
                && seen.insert(key.clone())
            {
                merged.push(key.clone());
                if merged.len() == want {
                    break 'fill;
                }
            }
        }
    }
    merged.shuffle(&mut StdRng::seed_from_u64(seed));
    merged
}

/// An equal share of keys from every key-prefix stratum of `label`.
async fn sample_strata(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    label: &str,
    want: usize,
    digits: u32,
    seed: u64,
) -> Result<(Vec<String>, usize)> {
    let prefixes = key_prefix_strata(label, digits);
    // Many strata are empty, so each one is asked for more than its even share.
    let per_stratum = (want * 4).div_ceil(prefixes.len()).max(2);
    let sem = Arc::new(Semaphore::new(QUERY_CONCURRENCY));
    let mut tasks = Vec::with_capacity(prefixes.len());
    for prefix in prefixes {
        let permit = sem.clone().acquire_owned().await?;
        let client = client.clone();
        let org = org_id.to_string();
        let gid = graph_id.to_string();
        let cypher = format!(
            "MATCH (n:{label}) WHERE n.key STARTS WITH '{prefix}' RETURN n.key LIMIT {per_stratum}"
        );
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            query_rows(&client, &org, &gid, &cypher, None).await
        }));
    }
    let mut strata = Vec::with_capacity(tasks.len());
    for task in tasks {
        let rows = task.await??;
        strata.push(rows.iter().filter_map(first_string).collect::<Vec<_>>());
    }
    let hit = strata.iter().filter(|s| !s.is_empty()).count();
    Ok((merge_strata(strata, want, seed), hit))
}

/// Count the incoming hasTag degree of each candidate tag. A tag whose count
/// fails is left out and counted: it has no known degree, and zero would be a
/// guess, most likely a wrong one, because a refused count is a large count.
async fn probe_tag_degrees(
    client: &LeylineClient,
    org_id: &str,
    graph_id: &str,
    candidates: &[String],
) -> Result<(Vec<TagDegree>, usize)> {
    let sem = Arc::new(Semaphore::new(QUERY_CONCURRENCY));
    let mut tasks = Vec::with_capacity(candidates.len());
    for tag in candidates {
        let permit = sem.clone().acquire_owned().await?;
        let client = client.clone();
        let org = org_id.to_string();
        let gid = graph_id.to_string();
        let tag = tag.clone();
        tasks.push(tokio::spawn(async move {
            let _permit = permit;
            let rows = query_rows(
                &client,
                &org,
                &gid,
                "MATCH (t:Tag {key: $key})<-[:hasTag]-(m) RETURN count(m)",
                Some(params_one("key", str_param(tag.clone()))),
            )
            .await;
            (tag, rows)
        }));
    }
    let mut outcomes = Vec::with_capacity(tasks.len());
    for task in tasks {
        outcomes.push(task.await?);
    }
    Ok(tag_degrees_from(outcomes))
}

/// Split probe outcomes into known degrees and a count of failures. The first
/// failure is printed, so the reason is not lost.
fn tag_degrees_from(outcomes: Vec<(String, Result<Vec<ResultRow>>)>) -> (Vec<TagDegree>, usize) {
    let mut degrees = Vec::with_capacity(outcomes.len());
    let mut failures = 0;
    for (key, rows) in outcomes {
        let degree = match rows {
            Ok(rows) => match rows.first().and_then(|r| r.first()) {
                Some(Some(ResultValue::Integer(n))) => Some(*n),
                // `count()` over no match is one row holding 0; anything else is not a count.
                _ => None,
            },
            Err(err) => {
                if failures == 0 {
                    eprintln!("Degree query failed for {key}: {err:#}");
                }
                None
            }
        };
        match degree {
            Some(degree) => degrees.push(TagDegree { key, degree }),
            None => failures += 1,
        }
    }
    (degrees, failures)
}

/// How many sampled Person keys are looked up in the graph.
const KEYS_CHECKED: usize = 21;

/// The birthdays found by the key lookups, and how many keys were not in the
/// graph. A person with no birthday is still in the graph.
fn key_presence(lookups: &[Vec<ResultRow>]) -> (Vec<String>, usize) {
    let mut birthdays = Vec::new();
    let mut missing = 0;
    for rows in lookups {
        match rows.first() {
            Some(row) => birthdays.extend(first_string(row)),
            None => missing += 1,
        }
    }
    (birthdays, missing)
}

/// More than half of the checked keys absent: the keys are not this graph's.
fn mostly_missing(checked: usize, missing: usize) -> bool {
    missing * 2 > checked
}

/// Split pair-query outcomes into the pairs found and a count of failed
/// queries. A query that returned no row is not a failure: that person has
/// nobody two hops away. The first failure is printed.
fn person_pairs_from(outcomes: Vec<(String, Result<Vec<ResultRow>>)>) -> (Vec<[String; 2]>, usize) {
    let mut pairs = Vec::new();
    let mut failures = 0;
    for (key, rows) in outcomes {
        match rows {
            Ok(rows) => {
                if let Some(other) = rows.first().and_then(first_string) {
                    pairs.push([key, other]);
                }
            }
            Err(err) => {
                if failures == 0 {
                    eprintln!("Pair query failed for {key}: {err:#}");
                }
                failures += 1;
            }
        }
    }
    (pairs, failures)
}

/// The `top` highest-degree tags, hottest first; ties keep key order.
pub fn rank_hot_tags(mut degrees: Vec<TagDegree>, top: usize) -> Vec<TagDegree> {
    degrees.sort_by(|a, b| b.degree.cmp(&a.degree).then_with(|| a.key.cmp(&b.key)));
    degrees.truncate(top);
    degrees
}

pub async fn run_sample(conn: &ConnectionConfig, args: SampleArgs) -> Result<()> {
    let client = conn.build_client(true, QUERY_CONCURRENCY, 60)?;
    let org = conn.organization_id.as_str();
    let graph = args.graph_id.as_str();

    eprintln!("Sampling keys from graph {graph}...");
    let (method, person_keys, tag_keys, forum_keys, person_strata_hit) =
        if let Some(dir) = &args.data_dir {
            let dataset = resolve_local_dataset(dir)?;
            let cutoff = SnapshotCutoff::parse(&args.snapshot_at)?;
            let mut rng = StdRng::seed_from_u64(args.seed);
            let mut keys_of = |kind: &str, n: usize| -> Result<Vec<String>> {
                let mut ids = reservoir_sample_ids(&dataset, kind, n, &cutoff, &mut rng)?;
                ids.shuffle(&mut rng);
                Ok(ids.into_iter().map(|id| format!("{kind}:{id}")).collect())
            };
            (
                "csv-reservoir",
                keys_of("Person", args.persons)?,
                keys_of("Tag", args.tags)?,
                keys_of("Forum", args.forums)?,
                0,
            )
        } else {
            let digits = args.strata_digits;
            let (persons, hit) = sample_strata(
                &client,
                org,
                graph,
                "Person",
                args.persons,
                digits,
                args.seed,
            )
            .await?;
            let (tags, _) =
                sample_strata(&client, org, graph, "Tag", args.tags, digits, args.seed).await?;
            let (forums, _) =
                sample_strata(&client, org, graph, "Forum", args.forums, digits, args.seed).await?;
            ("key-prefix-strata", persons, tags, forums, hit)
        };

    if person_keys.is_empty() {
        bail!("no Person keys sampled from graph {graph}");
    }

    // Look a few sampled persons up: this proves the keys are in the graph and
    // gives the birthday the filtered-scan shape compares against.
    let mut lookups = Vec::new();
    for key in person_keys.iter().take(KEYS_CHECKED) {
        lookups.push(
            query_rows(
                &client,
                org,
                graph,
                "MATCH (p:Person {key: $key}) RETURN p.birthday",
                Some(params_one("key", str_param(key.clone()))),
            )
            .await?,
        );
    }
    let checked = lookups.len();
    let (mut birthdays, missing) = key_presence(&lookups);
    if mostly_missing(checked, missing) {
        bail!(
            "{missing} of {checked} sampled Person keys are not in graph {graph}: \
             --data-dir is not the dataset this graph was imported from"
        );
    }
    birthdays.sort();

    // Hot tags: the true top of every tag when the aggregation can run.
    let global_query = format!(
        "MATCH (t:Tag)<-[:hasTag]-(m) RETURN t.key, count(m) ORDER BY count(m) DESC LIMIT {}",
        args.hot_tags
    );
    let mut hot: Option<(&str, Vec<TagDegree>)> = None;
    if args.hot_tag_method == HotTagMethod::Global {
        match query_rows(&client, org, graph, &global_query, None).await {
            Ok(rows) => {
                hot = Some((
                    "global-degree-interactive",
                    rows.iter().filter_map(key_and_count).collect(),
                ));
            }
            Err(err) => {
                eprintln!(
                    "Interactive hot-tag ranking was refused ({err:#}); running it as a query job..."
                );
                let (outcome, _) = run_query_job(
                    &client,
                    org,
                    graph,
                    &global_query,
                    Duration::from_secs(2),
                    Duration::from_secs(args.hot_tag_timeout_seconds),
                )
                .await;
                if let (true, Some(job_id)) = (outcome.succeeded(), &outcome.job_id) {
                    match first_job_rows(&client, org, graph, job_id).await {
                        Ok(rows) => {
                            hot = Some((
                                "global-degree-job",
                                rows.iter().filter_map(key_and_count).collect(),
                            ));
                        }
                        Err(detail) => eprintln!("Could not read the job's rows: {detail}"),
                    }
                } else {
                    eprintln!(
                        "Hot-tag job ended {}: {}",
                        outcome.status,
                        outcome
                            .failure_reason
                            .as_deref()
                            .unwrap_or("no reason given")
                    );
                }
            }
        }
    }
    let (hot_tag_method, hot_tags_exact, hot_tag_degrees, hot_tag_probe_failures) = match hot {
        Some((method, degrees)) if !degrees.is_empty() => {
            (method, true, rank_hot_tags(degrees, args.hot_tags), 0)
        }
        _ => {
            eprintln!("Probing the degree of {} sampled tags...", tag_keys.len());
            let (degrees, failures) = probe_tag_degrees(&client, org, graph, &tag_keys).await?;
            if failures > 0 {
                if degrees.is_empty() {
                    bail!(
                        "the degree query failed for all {failures} sampled tags: no hot tag is known"
                    );
                }
                eprintln!(
                    "warning: the degree query failed for {failures} of {} sampled tags. \
                     They are left out of the ranking; a refused count is likely a large one, \
                     so the hot tags may not be the hottest sampled.",
                    tag_keys.len()
                );
            }
            (
                "stratified-degree-probe",
                false,
                rank_hot_tags(degrees, args.hot_tags),
                failures,
            )
        }
    };
    if let Some(top) = hot_tag_degrees.first() {
        eprintln!(
            "Hottest tag ({hot_tag_method}): {} (degree {})",
            top.key, top.degree
        );
    }

    // Person pairs two hops apart, so common-neighbour counts are not all zero.
    let mut pair_outcomes = Vec::new();
    for key in person_keys.iter().take(args.pairs) {
        let mut params = params_one("key", str_param(key.clone()));
        params.insert("self".to_string(), str_param(key.clone()));
        let rows = query_rows(
            &client,
            org,
            graph,
            "MATCH (p:Person {key: $key})-[:knows]-()-[:knows]-(o:Person) WHERE o.key <> $self RETURN o.key LIMIT 1",
            Some(params),
        )
        .await;
        pair_outcomes.push((key.clone(), rows));
    }
    let (person_pairs, person_pair_queries_failed) = person_pairs_from(pair_outcomes);
    if person_pair_queries_failed > 0 {
        eprintln!(
            "warning: {person_pair_queries_failed} of {} pair queries failed; {} pairs were found.{}",
            person_keys.len().min(args.pairs),
            person_pairs.len(),
            if person_pairs.is_empty() {
                " With no pair, common_neighbors reads two sampled persons who are usually not two hops apart."
            } else {
                " common_neighbors reads only the pairs found."
            }
        );
    }

    let sampled = SampledKeys {
        graph_id: args.graph_id.clone(),
        scale: args.scale,
        person_keys,
        tag_keys,
        hot_tag_keys: hot_tag_degrees.iter().map(|t| t.key.clone()).collect(),
        forum_keys,
        sample_birthday: birthdays
            .get(birthdays.len() / 2)
            .cloned()
            .unwrap_or_else(|| "1985-01-01".to_string()),
        person_pairs,
        sampling: Some(SamplingProvenance {
            method: method.to_string(),
            seed: args.seed,
            person_strata_hit,
            hot_tag_method: hot_tag_method.to_string(),
            hot_tags_exact,
            hot_tag_degrees,
            hot_tag_probe_failures,
            person_keys_checked: checked,
            person_keys_missing: missing,
            person_pair_queries_failed,
        }),
        run: Some(RunMetadata::new(conn.probe_http_protocol().await)),
    };

    let json = serde_json::to_string_pretty(&sampled)?;
    write_json_file(&args.out, &json)?;
    eprintln!(
        "Saved {} persons, {} tags ({} hot), {} forums, {} person pairs to {}",
        sampled.person_keys.len(),
        sampled.tag_keys.len(),
        sampled.hot_tag_keys.len(),
        sampled.forum_keys.len(),
        sampled.person_pairs.len(),
        args.out.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strata_cover_every_leading_digit() {
        let one = key_prefix_strata("Person", 1);
        assert_eq!(one.len(), 10);
        assert_eq!(one.first().unwrap(), "Person:0");
        assert_eq!(one.last().unwrap(), "Person:9");

        let two = key_prefix_strata("Person", 2);
        assert_eq!(two.len(), 90);
        assert_eq!(two.first().unwrap(), "Person:10");
        assert_eq!(two.last().unwrap(), "Person:99");
        assert_eq!(key_prefix_strata("Tag", 3).len(), 900);
    }

    #[test]
    fn merged_sample_draws_from_every_stratum_before_any_twice() {
        // A sample must not be one contiguous run of keys, such as all of stratum 0.
        let strata: Vec<Vec<String>> = (0..9)
            .map(|s| (0..50).map(|i| format!("Person:{}{i:03}", s + 1)).collect())
            .collect();
        let sample = merge_strata(strata.clone(), 27, 42);
        assert_eq!(sample.len(), 27);
        assert_eq!(sample.iter().collect::<BTreeSet<_>>().len(), 27);
        for lead in 1..=9 {
            let from_stratum = sample
                .iter()
                .filter(|k| k.starts_with(&format!("Person:{lead}")))
                .count();
            assert_eq!(from_stratum, 3, "stratum {lead}");
        }
        // The saved order is shuffled, so the first few keys are not one stratum.
        let leads: BTreeSet<char> = sample[..9]
            .iter()
            .map(|k| k.as_bytes()[7] as char)
            .collect();
        assert!(leads.len() >= 4, "{leads:?}");
        assert_eq!(
            merge_strata(strata.clone(), 27, 42),
            sample,
            "seeded order repeats"
        );
        assert_ne!(merge_strata(strata, 27, 43), sample);
    }

    #[test]
    fn merge_handles_empty_and_short_strata() {
        let strata = vec![
            vec![],
            vec!["Tag:1".to_string()],
            vec![
                "Tag:2".to_string(),
                "Tag:20".to_string(),
                "Tag:1".to_string(),
            ],
        ];
        let sample = merge_strata(strata, 10, 1);
        assert_eq!(
            sample.iter().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([
                "Tag:1".to_string(),
                "Tag:2".to_string(),
                "Tag:20".to_string()
            ])
        );
        assert!(merge_strata(Vec::new(), 5, 1).is_empty());
    }

    #[test]
    fn hot_tags_are_ranked_by_degree_over_all_candidates() {
        // The hottest tag is last in key order: looking at the first 25 keys misses it.
        let mut degrees: Vec<TagDegree> = (0..100)
            .map(|i| TagDegree {
                key: format!("Tag:{i:03}"),
                degree: i,
            })
            .collect();
        degrees.push(TagDegree {
            key: "Tag:zzz".to_string(),
            degree: 1_000_000,
        });
        let hot = rank_hot_tags(degrees, 3);
        let keys: Vec<&str> = hot.iter().map(|t| t.key.as_str()).collect();
        assert_eq!(keys, ["Tag:zzz", "Tag:099", "Tag:098"]);
    }

    #[test]
    fn a_tag_whose_count_failed_has_no_degree_and_is_counted() {
        let count =
            |n: i64| -> Result<Vec<ResultRow>> { Ok(vec![vec![Some(ResultValue::Integer(n))]]) };
        let (degrees, failures) = tag_degrees_from(vec![
            ("Tag:1".to_string(), count(40)),
            // The hottest tag: its count was refused.
            (
                "Tag:2".to_string(),
                Err(anyhow::anyhow!("HTTP 400 queryTimeout")),
            ),
            ("Tag:3".to_string(), count(0)),
            // A response that is not a count.
            ("Tag:4".to_string(), Ok(Vec::new())),
        ]);
        assert_eq!(failures, 2);
        let keys: Vec<(&str, i64)> = degrees.iter().map(|t| (t.key.as_str(), t.degree)).collect();
        // A real zero is a degree; a failure is not ranked as zero.
        assert_eq!(keys, [("Tag:1", 40), ("Tag:3", 0)]);
    }

    #[test]
    fn a_sample_mostly_absent_from_the_graph_is_refused() {
        let found = |birthday: Option<&str>| -> Vec<ResultRow> {
            vec![vec![birthday.map(|b| ResultValue::String(b.to_string()))]]
        };
        let absent = Vec::new;
        // A person with no birthday is present: only a lookup with no row is missing.
        let lookups = vec![
            found(Some("1984-06-01")),
            found(None),
            absent(),
            found(Some("1990-01-02")),
        ];
        let (birthdays, missing) = key_presence(&lookups);
        assert_eq!(birthdays, ["1984-06-01", "1990-01-02"]);
        assert_eq!(missing, 1);

        // 10 of 21 missing passes, 11 of 21 is refused; exactly half is allowed.
        assert!(!mostly_missing(KEYS_CHECKED, 10));
        assert!(mostly_missing(KEYS_CHECKED, 11));
        assert!(!mostly_missing(2, 1));
        assert!(mostly_missing(1, 1));
        assert!(!mostly_missing(0, 0));
    }

    #[test]
    fn a_failed_pair_query_is_counted_and_an_empty_one_is_not() {
        let other = |key: &str| -> Result<Vec<ResultRow>> {
            Ok(vec![vec![Some(ResultValue::String(key.to_string()))]])
        };
        let (pairs, failures) = person_pairs_from(vec![
            ("Person:1".to_string(), other("Person:9")),
            // Nobody two hops away.
            ("Person:2".to_string(), Ok(Vec::new())),
            (
                "Person:3".to_string(),
                Err(anyhow::anyhow!("HTTP 429 throttled")),
            ),
            ("Person:4".to_string(), other("Person:7")),
            (
                "Person:5".to_string(),
                Err(anyhow::anyhow!("HTTP 400 queryTimeout")),
            ),
        ]);
        assert_eq!(failures, 2);
        assert_eq!(
            pairs,
            [
                ["Person:1".to_string(), "Person:9".to_string()],
                ["Person:4".to_string(), "Person:7".to_string()],
            ]
        );
    }

    #[test]
    fn rows_parse_into_keys_and_degrees() {
        let row: ResultRow = vec![
            Some(ResultValue::String("Tag:7".to_string())),
            Some(ResultValue::Integer(42)),
        ];
        assert_eq!(first_string(&row).as_deref(), Some("Tag:7"));
        assert_eq!(
            key_and_count(&row),
            Some(TagDegree {
                key: "Tag:7".to_string(),
                degree: 42
            })
        );
        assert_eq!(key_and_count(&vec![None, None]), None);
    }
}
