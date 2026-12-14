#!/usr/bin/env bash
# Shared engine for the four-way EMR ablation runs.
#
# Do not call this directly; use one of:
#   scripts/run-pairs-with-combiner.sh
#   scripts/run-pairs-without-combiner.sh
#   scripts/run-stripes-with-combiner.sh
#   scripts/run-stripes-without-combiner.sh
#
# A run submits the Pipeline job with EMRDriver, waits for the step, downloads the
# four job outputs plus the step logs, extracts the Hadoop counters, verifies the
# final knowledge base, and samples 100 qualifying prefixes.
set -euo pipefail

SCRIPT_DIR=$(CDPATH= cd "$(dirname "$0")" && pwd)
ROOT=$(CDPATH= cd "$SCRIPT_DIR/.." && pwd)
cd "$ROOT"

JAR=target/dsp-assignment-2-1.0-SNAPSHOT.jar

usage() {
    cat <<EOF
usage: $(basename "$0") [flags]

The wrapper fixes impl.style and use.combiner. All flags are optional.

Load:
  --small                 reduced load: sample.percent=5
  --percent=N             explicit sample.percent (overrides --small), 1..100
  --input=URI             input override (slice, or text with -Dinput.format=text)

Output / analysis:
  --out-root=DIR          local artifact root (default: lab-run)
  --label=NAME            local run directory name (default: generated)
  --seed=N                seed for the random 100-prefix sample (default: random)
  --sample-count=N        prefixes to sample (default: 100)
  --min-rows=N            minimum distinct w3 for a prefix (default: 5)

EMR:
  --bucket=NAME           S3 bucket override
  --release=LABEL         EMR release (default: emr-5.36.0)
  --instance-count=N      cluster size (default: 2)
  --instance-type=TYPE    instance type (default: m4.large)
  --az=AZ                 availability zone
  --service-role=ROLE     default: EMR_DefaultRole
  --job-flow-role=ROLE    default: EMR_EC2_DefaultRole
  --timeout-min=N         step wait limit (default: 180)

Other:
  --build                 force a Maven rebuild before launching
  --dry-run               print the RunJobFlowRequest; no AWS calls, no download
  -h, --help              this help
EOF
}

die() {
    echo "[error] $*" >&2
    exit 1
}

[ $# -ge 2 ] || { usage >&2; exit 2; }
IMPL=$1
COMBINER=$2
shift 2

case "$IMPL" in pairs|stripes) ;; *) die "impl must be pairs or stripes, got: $IMPL" ;; esac
case "$COMBINER" in true|false) ;; *) die "combiner must be true or false, got: $COMBINER" ;; esac

percent_value=
small_seen=false
out_root=lab-run
label=
seed=
sample_count=100
min_rows=5
timeout_min=180
dry_run=false
force_build=false
driver_flags=()

while [ $# -gt 0 ]; do
    case "$1" in
        --small)                 small_seen=true ;;
        --percent=*)             percent_value=${1#*=} ;;
        --input=*)               driver_flags+=("$1") ;;
        --bucket=*)              driver_flags+=("$1") ;;
        --release=*)             driver_flags+=("$1") ;;
        --instance-count=*)      driver_flags+=("$1") ;;
        --instance-type=*)       driver_flags+=("$1") ;;
        --az=*)                  driver_flags+=("$1") ;;
        --service-role=*)        driver_flags+=("$1") ;;
        --job-flow-role=*)       driver_flags+=("$1") ;;
        --out-root=*)            out_root=${1#*=} ;;
        --label=*)               label=${1#*=} ;;
        --seed=*)                seed=${1#*=} ;;
        --sample-count=*)        sample_count=${1#*=} ;;
        --min-rows=*)            min_rows=${1#*=} ;;
        --timeout-min=*)         timeout_min=${1#*=} ;;
        --build)                 force_build=true ;;
        --dry-run)               dry_run=true ;;
        -h|--help)               usage; exit 0 ;;
        *)                       die "unknown flag: $1 (see --help)" ;;
    esac
    shift
done

if [ -n "$percent_value" ]; then
    percent=$percent_value
elif [ "$small_seen" = true ]; then
    percent=5
else
    percent=100
fi

case "$percent" in ''|*[!0-9]*) die "--percent must be an integer, got: $percent" ;; esac
[ "$percent" -ge 1 ] && [ "$percent" -le 100 ] || die "--percent must be in 1..100, got: $percent"
case "$sample_count" in ''|*[!0-9]*) die "--sample-count must be an integer" ;; esac
case "$min_rows" in ''|*[!0-9]*) die "--min-rows must be an integer" ;; esac
case "$timeout_min" in ''|*[!0-9]*) die "--timeout-min must be an integer" ;; esac
[ "$sample_count" -ge 1 ] || die "--sample-count must be >= 1"
[ "$min_rows" -ge 1 ] || die "--min-rows must be >= 1"

if [ -z "$label" ]; then
    label="$IMPL-combiner-$COMBINER-${percent}pct-$(date +%s)"
fi
out="$out_root/$label"
mkdir -p "$out/logs" "$out/s3-output"

launch_log="$out/launch.log"
run_txt="$out/run.txt"
started=$(date -u +%Y-%m-%dT%H:%M:%SZ)

cluster=
step=
input_uri=
run_s3=
status=starting

write_run_meta() {
    cat > "$run_txt" <<EOF
impl=$IMPL
combiner=$COMBINER
percent=$percent
sample_percent=$percent
input=${input_uri:-<driver default: full corpus>}
bucket=${bucket:-<account-derived>}
cluster=${cluster:-}
step=${step:-}
s3_run=${run_s3:-}
out=$out
started=$started
finished=${finished:-}
status=$status
sample_count=$sample_count
min_rows=$min_rows
sample_seed=${actual_seed:-}
EOF
}
write_run_meta

need_build=$force_build
if [ ! -f "$JAR" ] || [ ! -f target/cp.txt ] || [ ! -d target/classes ]; then
    need_build=true
fi
if [ "$need_build" = true ]; then
    echo "[build] mvn package + classpath"
    mvn -q -B -DskipTests -Denforcer.skip=true package \
        dependency:build-classpath -Dmdep.outputFile=target/cp.txt
fi
[ -f target/cp.txt ] || die "target/cp.txt missing; run: mvn dependency:build-classpath -Dmdep.outputFile=target/cp.txt"
CP="target/classes:$(cat target/cp.txt)"

if [ "$dry_run" = true ]; then
    echo "[dry-run] $IMPL combiner=$COMBINER percent=$percent"
    java -cp "$CP" com.dsp.EMRDriver "$IMPL" "$COMBINER" \
        --percent="$percent" --dry-run "${driver_flags[@]}" | tee "$launch_log"
    status=dry-run
    finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    write_run_meta
    echo "[dry-run] launch request saved to $launch_log"
    exit 0
fi

command -v aws >/dev/null 2>&1 || die "aws CLI not found on PATH"
aws sts get-caller-identity >/dev/null 2>&1 \
    || die "no usable AWS credentials (aws sts get-caller-identity failed)"

echo "[launch] $IMPL combiner=$COMBINER percent=$percent"
set +e
java -cp "$CP" com.dsp.EMRDriver "$IMPL" "$COMBINER" \
    --percent="$percent" "${driver_flags[@]}" | tee "$launch_log"
release_status=${PIPESTATUS[0]}
set -e
[ "$release_status" -eq 0 ] || die "EMRDriver failed (exit $release_status); see $launch_log"

cluster=$(sed -n 's/^Job flow id: //p' "$launch_log" | tail -1)
input_uri=$(sed -n 's/^Input: //p' "$launch_log" | tail -1)
output_uri=$(sed -n 's/^Output: //p' "$launch_log" | tail -1)
[ -n "$cluster" ] || die "could not parse the job flow id from $launch_log"
[ -n "$output_uri" ] || die "could not parse the output URI from $launch_log"
run_s3=${output_uri%/final/}
rest=${run_s3#s3://}
bucket=${rest%%/*}
status=running
write_run_meta
echo "[launch] cluster=$cluster"
echo "[launch] s3 run=$run_s3"

step=
for _ in $(seq 1 90); do
    step=$(aws emr list-steps --cluster-id "$cluster" \
        --query "Steps[?Name=='pipeline'].Id | [0]" --output text 2>/dev/null || true)
    if [ -n "$step" ] && [ "$step" != "None" ]; then
        break
    fi
    step=
    sleep 10
done
[ -n "$step" ] || die "step 'pipeline' never appeared on cluster $cluster"
echo "[wait] step=$step (timeout ${timeout_min}m)"
write_run_meta

deadline=$(( $(date +%s) + timeout_min * 60 ))
step_failed=false
while :; do
    state=$(aws emr describe-step --cluster-id "$cluster" --step-id "$step" \
        --query 'Step.Status.State' --output text 2>/dev/null || echo UNKNOWN)
    case "$state" in
        COMPLETED) echo "[wait] step COMPLETED"; break ;;
        FAILED|CANCELLED|INTERRUPTED)
            echo "[wait] step $state" >&2
            step_failed=true
            break
            ;;
    esac
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "[wait] timeout after ${timeout_min}m (state=$state)" >&2
        step_failed=true
        break
    fi
    sleep 30
done
status=$( [ "$step_failed" = true ] && echo failed || echo completed )
write_run_meta

echo "[download] logs"
mkdir -p "$out/logs"
if ! aws s3 cp --recursive --only-show-errors \
        "s3://$bucket/logs/$cluster/steps/$step/" "$out/logs/"; then
    echo "[warn] could not download step logs" >&2
fi

echo "[download] outputs"
for d in job1_counts job2_params job3_probs final; do
    mkdir -p "$out/s3-output/$d"
    if ! aws s3 sync --only-show-errors "$run_s3/$d" "$out/s3-output/$d"; then
        echo "[warn] missing output: $run_s3/$d" >&2
    fi
done

if [ ! -s "$out/s3-output/final/part-r-00000" ]; then
    echo "[error] final output was not downloaded; cannot analyze" >&2
    [ "$step_failed" = true ] && exit 1
    exit 1
fi

echo "[analyze]"
analyze_args=(--dir "$out" --sample-count "$sample_count" --min-rows "$min_rows")
if [ -n "$seed" ]; then
    analyze_args+=(--seed "$seed")
fi
set +e
python3 "$SCRIPT_DIR/analyze-run.py" "${analyze_args[@]}"
analyze_status=$?
set -e
actual_seed=$(sed -n 's/^seed=//p' "$out/sample/sample-summary.txt" 2>/dev/null || true)
finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)
write_run_meta

if [ "$step_failed" = true ]; then
    exit 1
fi
exit "$analyze_status"
