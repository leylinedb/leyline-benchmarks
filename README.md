# Leyline Benchmarks

Publicly reproducible scale, latency, throughput, durability, and graph-analytics benchmarks for [Leyline](https://leylinedb.com), built entirely on the official public Rust SDK ([`leylinedb`](https://crates.io/crates/leylinedb)).

Every benchmark runs against the public API (`https://api.leylinedb.com`) with ordinary customer credentials (`LEYLINE_API_KEY` and `LEYLINE_ORGANIZATION_ID`). Nothing here uses an internal endpoint or an internal metric.

## Commands

| Command | What it does |
|---|---|
| `prepare` | Rewrites a merged-fk or raw-mode LDBC SNB dataset as projected CSVs: 8 node and 23 edge types |
| `import` | Imports the dataset by file upload (SF1, SF10) or in place from your S3 bucket (SF100 and above) |
| `export` | Times an export of the graph to your own S3 bucket |
| `sample` | Samples Person, Tag and Forum keys from the whole keyspace, and finds the hottest tags |
| `matrix` | Runs the 24 query shapes: estimate, `EXPLAIN`, cold trials and warm trials |
| `ladder` | Runs an open-loop read, synchronous-write, queued-write or mixed load, with a durability audit |
| `algorithms` | Runs built-in graph algorithms (PageRank, PPR, WCC, CDLP, Louvain, BFS, SSSP, LCC, Triangle Count, SCC, K-Core) and verifies what each wrote |
| `report` | Merges the ladder files of one multi-worker run; `report homepage` prints one summary row |
| `connector` | Prints the IAM policies of your organization's S3 import connector |

## The dataset

The suite imports the [LDBC Social Network Benchmark](https://ldbcouncil.org/benchmarks/snb/) dataset.

**All 23 edge types.** LDBC datagen can write the same graph in two layouts. In `composite-merged-fk`, 13 of the 23 edge types are not files: they are foreign-key columns of the node files (`Comment.CreatorPersonId`, `Post.ContainerForumId`, `Person.LocationCityId`, and so on). An import that maps each file to one label would load those columns as plain properties and lose the edges: no `hasCreator`, no `replyOf`, no `isLocatedIn`. This suite always imports `composite-projected-fk`, where each of the 23 edge types is its own CSV directory beside the 8 node types:

- `datagen/generate_snb.sh` generates the projected layout directly (`--explode-edges`).
- `prepare` converts a merged-fk dataset you already have: it writes one edge file for each foreign-key column and removes the column from the node file. `import --local-dir` runs it for you.
- An in-place S3 import cannot rewrite files, so it refuses a merged-fk prefix.

Every import report records the layout, the number of node and edge types imported, and `complete_topology`. A report with `complete_topology: false` (a `--types` subset) is not a result for the SNB graph.

**`knows` is undirected.** Datagen writes each friendship once, with `Person1Id < Person2Id`. The suite keeps that one stored edge and matches it in both directions everywhere: every query writes `-[:knows]-`, never `-[:knows]->`. A directed match would see only the friends with a larger id, about half of each person's friends. A unit test checks every statement in the matrix and the ladder.

**Which rows the graph holds.** The generator has two modes, and they are different graphs:

- `--mode bi` (the default) writes the LDBC BI bulk-load set. Its `initial_snapshot/` holds every row created before the bulk-load threshold, *including rows that were deleted before it*: the deletes are in separate `deletes/` batches, which this suite does not apply. It imports as it is, from disk or from S3.
- `--mode raw` writes every row of the whole simulation with its `creationDate` and `deletionDate`. `prepare` keeps the rows alive at `--snapshot-at` (default `2013-01-01`): created before that instant and not deleted before it. `explicitlyDeleted` alone is not the test, because a deleted person also removes their messages, likes and memberships. Use raw mode for a graph with no deleted rows.

The import report states which of the two a graph is (`dataset.snapshot_semantics`). Compare results only between graphs of the same kind.

**A pinned generator.** `generate_snb.sh` runs `ldbc/datagen-standalone` version 0.5.1 by image digest, so one scale factor always yields the same files. Set `LDBC_DATAGEN_IMAGE` to use another build.

## Quick start (SF1)

```bash
# 1. Build the benchmark CLI
cargo build --release

# 2. Generate LDBC SNB SF1 (composite-projected-fk, bi mode)
./datagen/generate_snb.sh 1 ./data/snb-sf1
#    or, for a graph with no deleted rows:
#    ./datagen/generate_snb.sh --mode raw 1 ./data/snb-sf1-raw

# 3. Export your Leyline credentials
export LEYLINE_API_KEY="your-api-key"
export LEYLINE_ORGANIZATION_ID="your-org-id"

# 4. Import SF1 into a new graph (optionally placed in a graph group)
./target/release/leyline-benchmarks import \
  --scale sf1 \
  --group-name load-tests \
  --local-dir ./data/snb-sf1 \
  --out results/sf1/import.json

# 5. Sample keys from the whole keyspace, and the 10 hottest tags
./target/release/leyline-benchmarks sample \
  --scale sf1 \
  --graph-id <GRAPH_ID> \
  --data-dir ./data/snb-sf1 \
  --seed 42 \
  --out results/sf1/keys.json

# 6. Run the 24-shape query matrix: 25 warm trials a shape
./target/release/leyline-benchmarks matrix \
  --keys results/sf1/keys.json \
  --ensure-index \
  --out results/sf1/matrix.json

#    Cold start of one shape: 10 idle windows of 20 minutes, one request after each
./target/release/leyline-benchmarks matrix \
  --keys results/sf1/keys.json \
  --cold-rounds 10 --idle-minutes 20 --cold-shape point_lookup \
  --shapes point_lookup \
  --out results/sf1/matrix-cold.json

# 7. Run read, write and mixed throughput ladders
./target/release/leyline-benchmarks ladder \
  --keys results/sf1/keys.json \
  --mode read \
  --rates 25,50,100 \
  --stage-seconds 30 \
  --out results/sf1/ladder-read.json

./target/release/leyline-benchmarks ladder \
  --keys results/sf1/keys.json \
  --mode sync-write \
  --rates 5,10,20 \
  --stage-seconds 30 \
  --out results/sf1/ladder-sync-write.json

./target/release/leyline-benchmarks ladder \
  --keys results/sf1/keys.json \
  --mode mixed \
  --read-rate 50 --sync-rate 10 --queued-rate 50 \
  --stage-seconds 60 \
  --out results/sf1/ladder-mixed.json

# 8. Run all built-in graph algorithms on the same graph, and verify each result
./target/release/leyline-benchmarks algorithms \
  --scale sf1 \
  --graph-id <GRAPH_ID> \
  --keys results/sf1/keys.json \
  --all-algos \
  --out results/sf1/algorithms.json

# 9. Export the graph to your own bucket
./target/release/leyline-benchmarks export \
  --scale sf1 \
  --graph-id <GRAPH_ID> \
  --s3-bucket <YOUR_BUCKET> \
  --s3-prefix exports/sf1/run-1 \
  --s3-role-arn <YOUR_WRITER_ROLE_ARN> \
  --out results/sf1/export.json

# 10. Summaries
./target/release/leyline-benchmarks report --ladder-files results/sf1/ladder-read.json
./target/release/leyline-benchmarks report homepage --scale sf1 --dir results/sf1
```

Every command takes `--help`. Sampling, arrival times, the operation mix and key choice are seeded (`--seed`, default 42), so a run can be repeated.

## Methodology

### Keys

`MATCH (p:Person) RETURN p.key LIMIT 1000` returns the first 1,000 keys in key order: a few neighbouring index blocks, which a benchmark would then read again and again from cache. `sample` takes keys from the whole keyspace instead:

- with `--data-dir`, a uniform reservoir sample of the source CSVs (the directory you imported, or the output of `prepare`);
- without it, an equal share from each key-prefix stratum (`Person:10…` to `Person:99…`), found with `STARTS WITH`.

Hot tags are the true top `--hot-tags` of every tag by incoming `hasTag` degree: one aggregation, run as a query job when the interactive query is refused. If that cannot run, a stratified sample of tags is counted instead and the keys file says so (`sampling.hot_tags_exact: false`). A sampled tag whose count fails is left out and counted in `sampling.hot_tag_probe_failures`; with failures there, the hot tags may not be the hottest sampled, because a refused count is likely a large one.

`common_neighbors` reads pairs of persons two hops apart, found with one query for each of `--pairs` persons. Queries that failed are counted in `sampling.person_pair_queries_failed`. The shape reads the pairs that were found; only when none was found does it read two sampled persons, who are usually not two hops apart. The keys file records the method, the seed, and the degree of each hot tag.

### Latency matrix

- **Warm trials.** One unmeasured warm-up, then `--warm-trials` measured trials (default 25) for each shape.
- **Key rotation.** With `--key-mode rotate` (the default) each trial reads a different sampled key, which measures a working set. `--key-mode hot` repeats one key, which measures a single cached key. The report records the mode and the number of distinct keys of each shape. Do not compare the two.
- **Percentiles.** `p95_ms` is absent below 20 successful trials, where it would simply be the maximum. Every summary also gives the sample count, minimum, median, maximum, mean and standard deviation, and percentiles count successful trials only. Failed trials are counted, and their latency is reported separately (`error_p50_ms`, `error_max_ms`).
- **Cold trials.** One idle window makes one cold request: the first. Only that request counts, and only when the service itself reports a cold open (`cold_flag: true`). `cold` in the report gives the counts: first-after-idle trials, verified cold, reported warm, flag absent. With `--cold-shape <name>` only that shape runs after each idle window, so each of its cold samples has its own window. Without it, each round starts with a different shape; the shapes that run behind it are reported as `post_idle_trials`, which are not cold.
- **Refusals.** An interactive read can be refused: the time limit, the response size or the row limit. That is a result, not a missing value. With `--fallback-job` (default `true`) the same statement then runs as a query job, and the report gives its duration and read units beside the refusal.
- **Index shapes.** `sorted_page_indexed` and `keyset_page` need a sorted index on `Person(creationDate)`. `--ensure-index` creates it and waits; without it, and without the index, the two shapes are reported as skipped. `sorted_page` is the same sort without an index, for comparison.
- **Errors.** A failed call is recorded as `status`, `error_type`, `reason`, `message` and `request_id`. Response headers are never written to a report.

### The 24 query shapes

| Shape | Category | What it does |
|---|---|---|
| `point_lookup` | core | Point lookup by key |
| `point_lookup_miss` | core | Lookup of `Person:nonexistent-bench-key`: 0 rows |
| `hop1_knows` | core | 1-hop `knows` neighbourhood, `LIMIT 50` |
| `hop2_knows_count` | core | 2-hop friends-of-friends distinct count |
| `hub_tag_page` | core | First 100 messages of a hot tag |
| `hub_tag_count` | core | Degree count of a hot tag |
| `forum_members_page` | core | First 100 members of a forum |
| `filtered_scan` | core | Unindexed predicate over Person, `LIMIT 10` |
| `sorted_page` | core | `ORDER BY` an unindexed Person property, `LIMIT 100` |
| `label_count` | core | Count of all Comment nodes |
| `write_sync` | core | Synchronous node create, then read-your-writes at its generation |
| `ic_friend_recent_posts` | traversal | LDBC IC2 style: newest posts by friends (`knows`, `hasCreator`) |
| `ic_replies_to_person` | traversal | LDBC IC8 style: newest replies to a person's posts (`hasCreator`, `replyOf`) |
| `ic_friend_countries` | traversal | Friends grouped by country (`knows`, `isLocatedIn`, `isPartOf`) |
| `triangle_knows` | traversal | Cyclic pattern: triangles through one person |
| `common_neighbors` | traversal | Common friends of two persons two hops apart |
| `sorted_page_indexed` | index | `ORDER BY` an indexed Person property, `LIMIT 100` |
| `keyset_page` | index | Keyset pagination: a page of 100, then the next page by cursor |
| `weak_hop3_fanout` | weak point | 3-hop `knows` distinct count |
| `weak_varlen_1_2` | weak point | Variable-length `knows*1..2` distinct count |
| `weak_hub_orderby` | weak point | `ORDER BY` over the neighbours of a hot tag |
| `weak_rare_unindexed_comment` | weak point | Rare unindexed predicate over Comment |
| `weak_contains_scan` | weak point | Substring `CONTAINS` scan over `Comment.content` |
| `weak_global_hub_ranking` | weak point | Whole-graph aggregation: top 10 tags by degree |

The three traversal shapes over `hasCreator`, `replyOf`, `isLocatedIn` and `isPartOf` return rows only on a graph that has all 23 edge types. The weak-point shapes are there to find limits, and several are expected to be refused at large scale.

### Throughput ladder

- **Open loop.** Send times are fixed before the stage starts and do not wait for responses. `--arrival poisson` (the default) draws exponential gaps from a seeded generator, as independent callers arrive; `--arrival fixed` spaces requests evenly, which is the gentlest load a rate can be. The report records which.
- **Achieved rate.** `achieved_ok_rps` is `completed_ok / stage_seconds`: the requests offered inside the window that succeeded, over the length of the window. It cannot exceed `offered_rps`, the rate that was actually sent (`offered / stage_seconds`). `offered_rate` is the target. With fixed arrivals the two are equal; a Poisson stage sends a random number of requests, so `offered_rps`, and with it the achieved rate, can be a little above or below the target.
- **No survivorship bias.** `ok_latency_ms` covers requests that succeeded, `error_latency_ms` those that failed, and `all_attempts_latency_ms` every request. A stage where slow requests fail must not look fast.
- **The client is measured too.** `dispatch_lag_ms` is how late the load generator sent each request against its schedule, and `dropped_client_cap` counts arrivals it could not send. If either is large, the client was the limit, not the service. Histograms are owned by one aggregator task, so request tasks do not wait on a shared lock.
- **HTTP protocol.** The client offers HTTP/2 and multiplexes requests (`--http2`, the default); `--http1` forces HTTP/1.1. Each report records the protocol a probe request actually negotiated (`run.http_protocol`).
- **Queued writes.** A poller runs while the stage is sending. It asks `GetWrite` for every accepted queued write about every `--poll-interval-ms` (default 100), with bounded concurrency. `queued_visibility_lag_ms` is the time from the accept response to the first poll that saw the write committed; it overstates the true lag by at most one poll gap, which is reported as `poll_gap_ms`. `queued_commit_lag_ms`, the lag by the service's own clock, is absent: `GetWrite` returns no timestamps in this API version. `drain_seconds` measures one thing only: how long the backlog left at the end of the stage took to commit. `queued_commit_tps` is the queued writes seen committed over `commit_window_seconds`: the load window, the tail of late responses after it, and the drain.
- **Durability audit.** Each write increments one of `--write-counters` counter nodes. After the stage, every counter is read at the last committed generation and compared with the increments acknowledged for *that* counter. One sum over all counters would let a lost increment on one counter hide behind a doubled increment on another. A request that failed with an unknown outcome widens that counter's allowed range by one; the command fails when any counter is outside its range.
- **Retries.** A write refused with a temporary conflict (`materializationPending`, for example) is sent again with the same `clientToken`, so a first attempt that did commit is replayed and not applied twice. Retries are counted apart from requests.
- **Query cost.** Each stage reports the read units its requests metered and `estimated_query_cost_per_million_usd`: the list price of a million requests in that stage's mix.

### Multi-worker runs

Above a few hundred requests a second, run `ladder` on several machines in the service's region and merge the files:

```bash
leyline-benchmarks ladder --keys keys.json --mode read --rates 2000,4000 --worker-id w1 --out w1.json
leyline-benchmarks ladder --keys keys.json --mode read --rates 2000,4000 --worker-id w2 --out w2.json
leyline-benchmarks report --ladder-files w1.json w2.json --merged-out ladder-read.json
```

`report` adds files up only when they are one run: the same graph, scale, mode, arrival process, stage length, CLI build and HTTP protocol, with stage windows that overlap for at least `--min-overlap` of the stage (default 90%), and different workers. Otherwise it stops with the reason. Give each worker its own `--worker-id`: it is mixed into the seed, so the workers do not all send at the same instants. Histograms are merged exactly, and the write audits are merged counter by counter.

### Algorithms

Every option that changes the amount of work is written into the statement, not left to a server default: PageRank runs with `damping: 0.85` and `tolerance: 0.0`, so it runs all `--iterations` rounds and two runs do equal work. `--tolerance`, `--iterations`, `--edge-type` and `--undirected` change them, and the report records the values.

A job that reports success is not yet a result. After each job the suite reads the property back at the generation the job returned and requires that:

- the job wrote the property to at least one node (`nodes_written > 0`);
- a query finds the property on exactly that many nodes;
- for BFS, more than one node was reached;
- for WCC over every edge type, the number of components is at most `--max-component-ratio` of the nodes (default 5%). An SNB graph is almost one component; many components mean edges are missing. A job that reports no component count fails this check.

The command fails when a check fails. Because `knows` is stored once, analyse the friendship graph alone with `--edge-type knows --undirected`.

### Export

`export` creates an export to your bucket, starts it, and polls until it ends. `wall_seconds` is this client's view; `server_seconds` is the time between the export's own `createdAt` and its last state change. The report records the bytes written, the node and edge counts, and whether they match the graph. It never records the role ARN, and it removes anything shaped like an account id from the destination.

## Pricing

Cost estimates use Leyline's published customer list prices, in decimal gigabytes. They apply no free monthly allowance and no discount, so an invoice can only be lower. Every report that prices something includes the rates it used (`rate_card`).

| Meter | List price |
|---|---|
| Storage, data and indexes | $0.10 per GB-month |
| Import | $0.02 per GB of source data |
| Export | $0.02 per GB of the stored graph |
| Read requests | $3.00 per million |
| Write requests | $10.00 per million |
| Read units | $0.04 per million |
| Write units | $1.00 per million |

`estimated_customer_storage_usd_per_month` in the import report is the graph's data plus its indexes at the storage rate. It is what a customer pays to keep the graph, with no compute charge while it is idle.

## Report files

Every report starts with a `run` object: the CLI version, the git commit it was built from (`-dirty` when the tree had changes), the SDK version, the API version, the negotiated HTTP protocol, and the time. Results of different builds or protocols are not comparable without saying so.

Reports go under `results/`, which is ignored by git. Do not commit result files, credentials or bucket names to this repository.

`report homepage --scale <label> --dir <dir>` reads the `import*.json`, `export*.json`, `ladder*.json`, `algorithms*.json` and `matrix*.json` files of one scale and prints one JSON row for the benchmark table on the Leyline homepage. A value is filled only from a report that finished and passed its own checks; anything else is `--`. An import must have loaded all 8 node and 23 edge types, an export must have written as many nodes and edges as the graph holds, an algorithm's write-back must be verified, a ladder stage must have failed or dropped at most 1% of its requests and passed its write audit, and a cold start must have been reported cold by the service. On stderr it names the file and stage each value came from, and each report it passed over.

## Scaling to SF100 and above (in-place S3 import)

Generate the dataset with the same image and arguments on a Spark cluster that writes to your own S3 bucket. Print the connector's trust policy with `leyline-benchmarks connector`, attach an IAM role in your AWS account, and run:

```bash
./target/release/leyline-benchmarks import \
  --scale sf100 \
  --s3-bucket <YOUR_BUCKET> \
  --s3-prefix snb/sf100 \
  --s3-role-arn <YOUR_READER_ROLE_ARN> \
  --s3-region us-east-1 \
  --out results/sf100/import.json
```

`--s3-prefix` is the datagen output directory; the import reads `graphs/csv/bi/composite-projected-fk/initial_snapshot/` under it. To import a `prepare` output you uploaded, give its prefix with `--s3-prefix-exact`.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```

The tests need no network and no credentials.

## License

Apache-2.0
