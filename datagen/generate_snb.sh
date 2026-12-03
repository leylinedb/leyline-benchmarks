#!/usr/bin/env bash
# Generate an LDBC SNB raw CSV dataset locally with Docker.
#
# Usage:
#   ./datagen/generate_snb.sh 1 ./data/snb-sf1
#   ./datagen/generate_snb.sh 10 ./data/snb-sf10
#
# For SF100+ (156 GB to 2 TB), run the same ldbc/ldbc_snb_datagen_spark image
# on an EC2/Spark cluster writing directly to your S3 bucket.
set -euo pipefail

SF="${1:-1}"
OUT_DIR="${2:-./data/snb-sf${SF}}"
MEM_GB="${LDBC_MEM_GB:-8}"
IMAGE="${LDBC_DATAGEN_IMAGE:-ldbc/datagen-standalone:0.5.1-2.12_spark3.2}"

mkdir -p "${OUT_DIR}"
ABS_OUT="$(cd "${OUT_DIR}" && pwd)"

echo "Generating LDBC SNB SF${SF} (raw composite-merged-fk CSV) into ${ABS_OUT} ..."
docker run --rm \
  --user "$(id -u):$(id -g)" \
  -v "${ABS_OUT}:/out" \
  "${IMAGE}" \
  --parallelism "$(nproc)" \
  --memory "${MEM_GB}g" \
  -- \
  --format csv \
  --scale-factor "${SF}" \
  --mode raw \
  --output-dir /out

# Remove the intermediate Parquet copy written beside the raw CSVs.
rm -rf "${ABS_OUT}/graphs/parquet"

echo "Done. Raw CSVs written under: ${ABS_OUT}/graphs/csv/raw/composite-merged-fk/"
