#!/usr/bin/env bash
# Generate an LDBC SNB dataset locally with Docker, in the layout the benchmark
# imports: composite-projected-fk, where each of the 23 edge types is its own
# CSV directory beside the 8 node types.
#
# Usage:
#   ./datagen/generate_snb.sh [--mode bi|raw] <scale-factor> [output-dir]
#
#   ./datagen/generate_snb.sh 1 ./data/snb-sf1
#   ./datagen/generate_snb.sh --mode raw 10 ./data/snb-sf10-raw
#
# --mode bi (default)
#     The LDBC BI bulk-load set. The import reads
#     <output-dir>/graphs/csv/bi/composite-projected-fk/initial_snapshot/
#     as it is, from disk or in place from S3. Note what it holds: every row
#     created before the bulk-load threshold, including rows deleted before it.
#     The deletes are in the deletes/ batches beside it, which the benchmark
#     does not apply.
#
# --mode raw
#     Every row of the whole simulation with its creationDate and deletionDate,
#     under <output-dir>/graphs/csv/raw/composite-projected-fk/. Not importable
#     as it is: `leyline-benchmarks prepare` (or `import --local-dir`, which
#     runs it) keeps the rows alive at --snapshot-at and drops the deletion
#     columns. Use it for a graph with no deleted rows.
#
# The generator image is pinned by digest, so the same scale factor yields the
# same dataset. Set LDBC_DATAGEN_IMAGE to use another build.
#
# For SF100 and above, run the same image on a Spark cluster writing to your
# own S3 bucket, with the same arguments after the `--`.
set -euo pipefail

DATAGEN_VERSION="0.5.1"
DEFAULT_IMAGE="ldbc/datagen-standalone:${DATAGEN_VERSION}-2.12_spark3.2@sha256:21bcfc0d8519bb98ac9ba2827494a07b8ab0dc753b9d4b1bafa1ebc7f611b3d1"

usage() {
  sed -n '2,29p' "$0" | sed 's/^# \{0,1\}//'
}

MODE="bi"
POSITIONAL=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      MODE="${2:?--mode needs a value: bi or raw}"
      shift 2
      ;;
    --mode=*)
      MODE="${1#--mode=}"
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    -*)
      echo "unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

case "${MODE}" in
  bi | raw) ;;
  *)
    echo "--mode must be bi or raw, not '${MODE}'" >&2
    exit 2
    ;;
esac

SF="${POSITIONAL[0]:-1}"
OUT_DIR="${POSITIONAL[1]:-./data/snb-sf${SF}}"
MEM_GB="${LDBC_MEM_GB:-8}"
IMAGE="${LDBC_DATAGEN_IMAGE:-${DEFAULT_IMAGE}}"
PARALLELISM="${LDBC_PARALLELISM:-$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 4)}"

mkdir -p "${OUT_DIR}"
ABS_OUT="$(cd "${OUT_DIR}" && pwd)"

if [[ "${MODE}" == "bi" ]]; then
  CSV_DIR="${ABS_OUT}/graphs/csv/bi/composite-projected-fk/initial_snapshot"
else
  CSV_DIR="${ABS_OUT}/graphs/csv/raw/composite-projected-fk"
fi

echo "Generating LDBC SNB SF${SF} (--mode ${MODE}, composite-projected-fk CSV) into ${ABS_OUT}"
echo "Image: ${IMAGE}"

# The generator runs as the image's own user: with another uid Spark cannot
# resolve a home directory or a user name, and fails while still exiting 0.
docker run --rm \
  -v "${ABS_OUT}:/out" \
  "${IMAGE}" \
  --parallelism "${PARALLELISM}" \
  --memory "${MEM_GB}g" \
  -- \
  --format csv \
  --scale-factor "${SF}" \
  --mode "${MODE}" \
  --explode-edges \
  --output-dir /out

# Hand the files to the calling user, and drop the Parquet copy the generator
# writes beside the CSVs.
docker run --rm \
  -v "${ABS_OUT}:/out" \
  --entrypoint /bin/sh \
  "${IMAGE}" \
  -c "rm -rf /out/graphs/parquet && chown -R $(id -u):$(id -g) /out"

# The generator's exit status does not prove it wrote anything: count the output.
TYPE_COUNT=0
for section in static dynamic; do
  if [[ -d "${CSV_DIR}/${section}" ]]; then
    for type_dir in "${CSV_DIR}/${section}"/*/; do
      if compgen -G "${type_dir}*.csv" >/dev/null; then
        TYPE_COUNT=$((TYPE_COUNT + 1))
      fi
    done
  fi
done
if [[ "${TYPE_COUNT}" -ne 31 ]]; then
  echo "error: expected CSVs for 31 types (8 node, 23 edge) under ${CSV_DIR}, found ${TYPE_COUNT}" >&2
  echo "The generator did not finish: read its output above." >&2
  exit 1
fi

echo "Done: 8 node and 23 edge types under ${CSV_DIR}"
if [[ "${MODE}" == "raw" ]]; then
  echo "Raw mode holds deleted rows. Import it with:"
  echo "  leyline-benchmarks import --scale sf${SF} --local-dir ${OUT_DIR} --snapshot-at 2013-01-01"
else
  echo "Import it with:"
  echo "  leyline-benchmarks import --scale sf${SF} --local-dir ${OUT_DIR}"
fi
