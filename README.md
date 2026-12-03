# Leyline Benchmarks

Publicly reproducible scale, latency, throughput, durability, and graph-analytics benchmarks for [Leyline](https://leylinedb.com), built entirely on the official public Rust SDK ([`leylinedb`](https://crates.io/crates/leylinedb)).

## What this suite measures

Every benchmark runs against the public API (`https://api.leylinedb.com`) using standard customer credentials (`LEYLINE_API_KEY` and `LEYLINE_ORGANIZATION_ID`):

1. **LDBC SNB Bulk Import (`import`)** — ingests untouched LDBC Social Network Benchmark raw CSVs (`composite-merged-fk`) from SF1 (~1.2 GB) up to SF1000+ (1.2–2 TB), via either file upload (SF1/SF10) or in-place S3 connector (`--s3-source`, SF100+).
2. **Cold vs. Warm Query Matrix (`matrix`)** — runs `EstimateQuery`, `EXPLAIN`, interleaved cold trials (after 20-minute idle windows), and warm trials across 10 representative shapes:
   - Point lookup, 1-hop neighborhood, 2-hop distinct count
   - Super-node hub pagination and degree count
   - Forum member page, unindexed filtered scan, sorted page, label count
   - Synchronous write + read-your-writes verification
3. **Open-Loop Throughput & Durability Ladders (`ladder`)** — measures reads (`60%` point / `30%` 1-hop / `10%` hub), synchronous writes, queued writes, and simultaneous mixed workloads with:
   - Open-loop arrival pacing and explicit client-drop accounting
   - `HdrHistogram` latency recording (exportable and mergeable across distributed workers via `report`)
   - Exact post-stage durability audit (verifies every acknowledged sync and queued increment against counter totals)
4. **Built-in Graph Analytics (`algorithms`)** — runs PageRank, WCC, and CDLP directly on the same graph with zero ETL and records wall time and metered Read Units.

## Quick start (SF1)

```bash
# 1. Build the benchmark CLI
cargo build --release

# 2. Generate LDBC SNB SF1 raw CSVs (~1.2 GB)
chmod +x datagen/generate_snb.sh
./datagen/generate_snb.sh 1 ./data/snb-sf1

# 3. Export your Leyline credentials
export LEYLINE_API_KEY="your-api-key"
export LEYLINE_ORGANIZATION_ID="your-org-id"

# 4. Import SF1 into a new graph (optionally placed in a graph group)
./target/release/leyline-benchmarks import \
  --scale sf1 \
  --group-name load-tests \
  --local-dir ./data/snb-sf1 \
  --out results/sf1/import.json

# 5. Sample real Person, Tag, hot-hub Tag, and Forum keys
./target/release/leyline-benchmarks sample \
  --scale sf1 \
  --graph-id <GRAPH_ID> \
  --out results/sf1/keys.json

# 6. Run the 10-shape query matrix (add --cold-rounds 10 --idle-minutes 20 for full cold trials)
./target/release/leyline-benchmarks matrix \
  --keys results/sf1/keys.json \
  --warm-trials 10 \
  --out results/sf1/matrix.json

# 7. Run read and mixed throughput ladders
./target/release/leyline-benchmarks ladder \
  --keys results/sf1/keys.json \
  --mode read \
  --rates 25,50,100 \
  --stage-seconds 30 \
  --out results/sf1/ladder-read.json

./target/release/leyline-benchmarks ladder \
  --keys results/sf1/keys.json \
  --mode mixed \
  --read-rate 50 --sync-rate 10 --queued-rate 50 \
  --stage-seconds 60 \
  --out results/sf1/ladder-mixed.json

# 8. Run built-in PageRank & WCC on the same graph
./target/release/leyline-benchmarks algorithms \
  --scale sf1 \
  --graph-id <GRAPH_ID> \
  --algos pagerank,wcc \
  --out results/sf1/algorithms.json

# 9. Render or merge multi-worker ladder histograms
./target/release/leyline-benchmarks report \
  --ladder-files results/sf1/ladder-read.json
```

## Scaling to SF100 / SF300 / SF1000+ (In-Place S3 Import)

For large scale factors, place the raw SNB CSVs in your own S3 bucket, print the connector trust policy with `leyline-benchmarks connector`, attach an IAM role in your AWS account, and run:

```bash
./target/release/leyline-benchmarks import \
  --scale sf1000 \
  --s3-bucket <YOUR_BUCKET> \
  --s3-prefix snb/sf1000-raw \
  --s3-role-arn arn:aws:iam::<YOUR_ACCOUNT>:role/<YOUR_READER_ROLE> \
  --s3-region us-east-1 \
  --out results/sf1000/import.json
```

For high-TPS read/write ladders (above ~100–200 req/s), run `ladder` from in-region EC2/ECS instances (avoiding workstation RTT/TLS bottlenecks) and combine the per-worker JSON outputs with `leyline-benchmarks report --ladder-files worker1.json worker2.json ...`.

## License

Apache-2.0
