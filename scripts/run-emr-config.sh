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
# final knowledge base, and samples 100 qualifying prefixes. The jar is rebuilt before
# every real (non --dry-run) run.
#
# --small is a true load reduction: it reads only ~5% of the corpus bytes, taken
# as several block-aligned slices from spread offsets. --percent (sample.percent)
# remains the record-level hash filter and does NOT reduce the input scan.
set -euo pipefail

# AWS SDK/CLI region, matching EMRDriver.REGION. Exported so child processes
# (aws CLI, java EMRDriver) all use it; not configurable on purpose.
export AWS_DEFAULT_REGION=us-east-1

SCRIPT_DIR=$(CDPATH= cd "$(dirname "$0")" && pwd)
ROOT=$(CDPATH= cd "$SCRIPT_DIR/.." && pwd)
cd "$ROOT"

JAR=target/dsp-assignment-2-1.0-SNAPSHOT.jar
CORPUS_BUCKET=datasets.elasticmapreduce
CORPUS_KEY=ngrams/books/20090715/eng-us-all/3gram/data
# Fallback for --dry-run only; real runs query the object size.
CORPUS_BYTES=122328606063
SMALL_REGIONS=10

usage() {
    cat <<EOF
usage: $(basename "$0") [flags]

The wrapper fixes impl.style and use.combiner. All flags are optional.

Load:
  --small                 TRUE 5% load: run on ~5% of the corpus bytes
                          (block-aligned slices from spread offsets; default 10 regions)
  --small-percent=P       --small percentage of corpus bytes (default 5; implies --small)
  --small-regions=N       number of spread slices for --small (default 10)
  --small-input=URI       reuse a prebuilt slice file/directory, skip building
  --rebuild-small         rebuild the --small slices even if they already exist
  --percent=N             record-level sample.percent (does NOT reduce input scan)
  --input=URI             explicit input override (slice or text); not with --small

Output / analysis:
  --out-root=DIR          local artifact root (default: lab-run)
  --label=NAME            local run directory name (default: generated)
  --seed=N                seed for the random 100-prefix sample (default: random)
  --sample-count=N        prefixes to sample (default: 100)
  --min-rows=N            minimum distinct w3 for a prefix (default: 5)
  --skip-joint-check      skip the job3_probs scan (recommended for the full corpus)

EMR:
  --bucket=NAME           S3 bucket override
  --release=LABEL         EMR release (default: emr-5.36.0)
  --instance-count=N      cluster size incl. master (default: 8 = 1 master + 7 core;
                          the lab caps concurrent EC2 instances at 8)
  --instance-type=TYPE    instance type (default: m4.large)
  --az=AZ                 availability zone
  --ec2-key=NAME          EC2 key pair
  --ebs-gb=N              EBS volume size in GiB
  --reducers=N            number of Hadoop reducers
  --service-role=ROLE     default: EMR_DefaultRole
  --job-flow-role=ROLE    default: EMR_EC2_DefaultRole
  --timeout-min=N         step wait limit (default: 300, full-run budget)

Other:
  --build                 compatibility alias; real runs always rebuild the jar
  --dry-run               print the slice plan and RunJobFlowRequest; no AWS calls
  -h, --help              this help

The jar is rebuilt before every real run.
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
use_small=false
small_regions=$SMALL_REGIONS
small_percent=5
small_input=
rebuild_small=false
out_root=lab-run
label=
seed=
sample_count=100
min_rows=5
skip_joint_check=false
timeout_min=300
dry_run=false
bucket_opt=
input_opt=
driver_flags=()

while [ $# -gt 0 ]; do
    case "$1" in
        --small)                 use_small=true ;;
        --small-regions=*)       small_regions=${1#*=} ;;
        --small-percent=*)       small_percent=${1#*=}; use_small=true ;;
        --small-input=*)         small_input=${1#*=} ;;
        --rebuild-small)         rebuild_small=true ;;
        --percent=*)             percent_value=${1#*=} ;;
        --input=*)               input_opt=${1#*=} ;;
        --bucket=*)              bucket_opt=${1#*=}; driver_flags+=("$1") ;;
        --release=*)             driver_flags+=("$1") ;;
        --instance-count=*)      driver_flags+=("$1") ;;
        --instance-type=*)       driver_flags+=("$1") ;;
        --az=*)                  driver_flags+=("$1") ;;
        --ec2-key=*)             driver_flags+=("$1") ;;
        --ebs-gb=*)              driver_flags+=("$1") ;;
        --reducers=*)            driver_flags+=("$1") ;;
        --service-role=*)        driver_flags+=("$1") ;;
        --job-flow-role=*)       driver_flags+=("$1") ;;
        --out-root=*)            out_root=${1#*=} ;;
        --label=*)               label=${1#*=} ;;
        --seed=*)                seed=${1#*=} ;;
        --sample-count=*)        sample_count=${1#*=} ;;
        --min-rows=*)            min_rows=${1#*=} ;;
        --skip-joint-check)      skip_joint_check=true ;;
        --timeout-min=*)         timeout_min=${1#*=} ;;
        --build)                 ;; # compatibility no-op; real runs always build
        --dry-run)               dry_run=true ;;
        -h|--help)               usage; exit 0 ;;
        *)                       die "unknown flag: $1 (see --help)" ;;
    esac
    shift
done

if [ -n "$percent_value" ]; then
    percent=$percent_value
else
    percent=100
fi

if [ "$use_small" = true ] && [ -n "$input_opt" ]; then
    die "--small and --input are mutually exclusive"
fi
if [ -n "$small_input" ] && { [ "$use_small" = true ] || [ -n "$input_opt" ]; }; then
    die "--small-input cannot be combined with --small or --input"
fi
case "$percent" in ''|*[!0-9]*) die "--percent must be an integer, got: $percent" ;; esac
[ "$percent" -ge 1 ] && [ "$percent" -le 100 ] || die "--percent must be in 1..100, got: $percent"
case "$small_regions" in ''|*[!0-9]*) die "--small-regions must be an integer" ;; esac
[ "$small_regions" -ge 1 ] || die "--small-regions must be >= 1"
case "$small_percent" in ''|*[!0-9]*) die "--small-percent must be an integer" ;; esac
[ "$small_percent" -ge 1 ] && [ "$small_percent" -le 100 ] || die "--small-percent must be in 1..100"
case "$sample_count" in ''|*[!0-9]*) die "--sample-count must be an integer" ;; esac
case "$min_rows" in ''|*[!0-9]*) die "--min-rows must be an integer" ;; esac
case "$timeout_min" in ''|*[!0-9]*) die "--timeout-min must be an integer" ;; esac
[ "$sample_count" -ge 1 ] || die "--sample-count must be >= 1"
[ "$min_rows" -ge 1 ] || die "--min-rows must be >= 1"

if [ -z "$label" ]; then
    label="$IMPL-combiner-$COMBINER-${percent}pct-$(date +%s)"
    if [ "$use_small" = true ]; then
        label="$IMPL-combiner-$COMBINER-small${small_percent}pct-$(date +%s)"
    fi
fi
out="$out_root/$label"
mkdir -p "$out/logs" "$out/s3-output"

launch_log="$out/launch.log"
run_txt="$out/run.txt"
started=$(date -u +%Y-%m-%dT%H:%M:%SZ)

cluster=
step=
step_completed=false
cluster_terminated=false
termination_requested=false
input_uri=
run_s3=
status=starting
actual_seed=

load=full
if [ "$use_small" = true ] || [ -n "$small_input" ]; then
    load=small
elif [ "$percent" -lt 100 ]; then
    load=percent-only
fi

default_input="full corpus"
if [ "$load" = small ]; then
    default_input="<small input: resolving>"
elif [ "$load" = percent-only ]; then
    default_input="<full corpus, ${percent}% record filter>"
fi

request_cluster_termination() {
    if [ -n "$cluster" ] && [ "$cluster_terminated" != true ] \
            && [ "$termination_requested" != true ]; then
        termination_requested=true
        echo "[terminate] requesting termination of cluster $cluster" >&2
        if ! aws emr terminate-clusters --cluster-ids "$cluster" >/dev/null 2>&1; then
            echo "[warn] could not request termination of cluster $cluster" >&2
            termination_requested=false
        fi
    fi
}

on_exit() {
    local exit_status=$?
    trap - EXIT INT TERM
    if [ -z "$cluster" ] && [ -f "$launch_log" ]; then
        cluster=$(sed -n 's/^Job flow id: //p' "$launch_log" | tail -1)
    fi
    request_cluster_termination || true
    exit "$exit_status"
}

on_signal() {
    local signal=$1 exit_status=$2
    echo "[error] received $signal; aborting" >&2
    exit "$exit_status"
}

trap on_exit EXIT
trap 'on_signal INT 130' INT
trap 'on_signal TERM 143' TERM

write_run_meta() {
    cat > "$run_txt" <<EOF
impl=$IMPL
combiner=$COMBINER
percent=$percent
sample_percent=$percent
load=$load
input=${input_uri:-$default_input}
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

account_bucket() {
    if [ -n "$bucket_opt" ]; then
        printf '%s' "$bucket_opt"
    else
        printf 'dsp-assignment-2-%s' "$(aws sts get-caller-identity --query Account --output text)"
    fi
}

# Plan the --small input: several ~equal block-aligned slices spread across the object.
# Sets: small_bucket, small_prefix, small_part_mib, small_input, small_total_mib.
plan_small() {
    local corpus_bytes=$1
    local total_bytes=$(( corpus_bytes * small_percent / 100 ))
    small_part_mib=$(( total_bytes / small_regions / 1024 / 1024 ))
    [ "$small_part_mib" -ge 1 ] || die "--small slices would be smaller than 1 MiB"
    small_total_mib=$(( small_part_mib * small_regions ))
    small_prefix="lab-input/3gram-small-${small_percent}pct-${small_regions}r-${small_part_mib}mib"
    small_input="s3://$small_bucket/$small_prefix/"
}

build_small_slices() {
    local corpus_bytes=$1
    echo "[small] building ${small_regions} x ${small_part_mib} MiB slices (${small_total_mib} MiB total)"
    local i start out key uri
    for i in $(seq 0 $(( small_regions - 1 ))); do
        printf -v key '%s/part-%02d.seq' "$small_prefix" "$i"
        uri="s3://$small_bucket/$key"
        if [ "$rebuild_small" = false ] \
                && aws s3api head-object --bucket "$small_bucket" --key "$key" >/dev/null 2>&1; then
            echo "[small] reuse $uri"
            continue
        fi
        # Middle of band i, shifted back by half a slice, clamped at 0.
        start=$(( corpus_bytes * (2 * i + 1) / (2 * small_regions) - small_part_mib * 1024 * 1024 / 2 ))
        [ "$start" -ge 0 ] || start=0
        out="/tmp/dsp-small-${label}-part-$(printf '%02d' "$i").seq"
        python3 "$SCRIPT_DIR/make-corpus-slice.py" \
            --bucket "$CORPUS_BUCKET" --key "$CORPUS_KEY" \
            --start "$start" --size-mib "$small_part_mib" \
            --output "$out" --upload "$uri"
        rm -f "$out"
    done
}

if [ "$use_small" = true ]; then
    if [ "$dry_run" = true ]; then
        small_bucket=${bucket_opt:-dsp-assignment-2-000000000000}
        plan_small "$CORPUS_BYTES"
        echo "[dry-run] small plan: ${small_regions} slices x ${small_part_mib} MiB (${small_total_mib} MiB total)"
        echo "[dry-run] small input: $small_input"
    else
        small_bucket=$(account_bucket)
        corpus_bytes=$(aws s3api head-object --bucket "$CORPUS_BUCKET" --key "$CORPUS_KEY" \
            --query ContentLength --output text)
        plan_small "$corpus_bytes"
        build_small_slices "$corpus_bytes"
    fi
    input_uri=$small_input
    driver_flags+=("--input=$small_input")
elif [ -n "$small_input" ]; then
    input_uri=$small_input
    driver_flags+=("--input=$small_input")
elif [ -n "$input_opt" ]; then
    input_uri=$input_opt
    driver_flags+=("--input=$input_opt")
fi

write_run_meta

if [ "$dry_run" = true ]; then
    if [ ! -d target/classes ] || [ ! -f target/cp.txt ]; then
        echo "[build] mvn package + classpath (dry-run prerequisites missing)"
        mvn -q -B -Denforcer.skip=true -DskipTests package \
            dependency:build-classpath -Dmdep.outputFile=target/cp.txt
    fi
else
    echo "[build] mvn package + classpath (required before every real run)"
    mvn -q -B -Denforcer.skip=true -DskipTests package \
        dependency:build-classpath -Dmdep.outputFile=target/cp.txt
fi
[ -f target/cp.txt ] || die "target/cp.txt missing; run: mvn dependency:build-classpath -Dmdep.outputFile=target/cp.txt"
CP="target/classes:$(cat target/cp.txt)"

if [ "$dry_run" = true ]; then
    echo "[dry-run] $IMPL combiner=$COMBINER percent=$percent"
    java -cp "$CP" com.dsp.EMRDriver "$IMPL" "$COMBINER" \
        --percent="$percent" --dry-run ${driver_flags[@]+"${driver_flags[@]}"} | tee "$launch_log"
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
    --percent="$percent" ${driver_flags[@]+"${driver_flags[@]}"} | tee "$launch_log"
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
unknown_count=0
while :; do
    state=$(aws emr describe-step --cluster-id "$cluster" --step-id "$step" \
        --query 'Step.Status.State' --output text 2>/dev/null || echo UNKNOWN)
    case "$state" in
        COMPLETED)
            step_completed=true
            echo "[wait] step COMPLETED"
            break
            ;;
        FAILED|CANCELLED|INTERRUPTED)
            echo "[wait] step $state" >&2
            step_failed=true
            break
            ;;
    esac
    if [ "$state" = UNKNOWN ] || [ "$state" = None ]; then
        unknown_count=$((unknown_count + 1))
        if [ "$unknown_count" -ge 6 ]; then
            die "describe-step returned UNKNOWN 6 consecutive times; check AWS credentials and connectivity"
        fi
    else
        unknown_count=0
    fi
    if [ "$(date +%s)" -ge "$deadline" ]; then
        echo "[wait] timeout after ${timeout_min}m (state=$state)" >&2
        step_failed=true
        break
    fi
    sleep 30
done
status=$( [ "$step_failed" = true ] && echo failed || echo completed )
write_run_meta

if [ "$step_failed" = true ]; then
    request_cluster_termination || true
else
    echo "[wait] cluster termination (bounded by the AWS CLI waiter)"
    if aws emr wait cluster-terminated --cluster-id "$cluster"; then
        cluster_terminated=true
    else
        echo "[warn] cluster did not reach TERMINATED via the waiter; requesting termination" >&2
        request_cluster_termination || true
    fi
fi

echo "[download] logs"
mkdir -p "$out/logs"
logs_ready=false
for attempt in $(seq 1 10); do
    # syslog.gz is the file that carries the Hadoop counters, so wait for exactly that
    # one. stdout.gz may arrive much earlier and would not let the counter check pass.
    if aws s3api head-object --bucket "$bucket" --key "logs/$cluster/steps/$step/syslog.gz" \
            >/dev/null 2>&1; then
        logs_ready=true
        break
    fi
    [ "$attempt" -ge 10 ] || sleep 30
done
if [ "$logs_ready" != true ]; then
    echo "[warn] step syslog.gz did not appear in S3 after 10 checks; counters will be missing" >&2
fi
if ! aws s3 cp --recursive --only-show-errors \
        "s3://$bucket/logs/$cluster/steps/$step/" "$out/logs/"; then
    echo "[warn] could not download step logs" >&2
fi

echo "[download] outputs"
download_output() {
    local name=$1
    mkdir -p "$out/s3-output/$name"
    if ! aws s3 sync --only-show-errors "$run_s3/$name" "$out/s3-output/$name"; then
        die "could not download $run_s3/$name; the analysis needs it"
    fi
}

# Downloaded part files for one output directory. Empty part files are legitimate
# reducer output (an empty partition still writes part-r-NNNNN), so completeness is
# checked on all parts while require_parts insists on at least one non-empty part.
part_count() {
    find "$out/s3-output/$1" -maxdepth 1 -type f -name 'part-*' \
        | wc -l | tr -d ' '
}

nonempty_part_count() {
    find "$out/s3-output/$1" -maxdepth 1 -type f -name 'part-*' -size +0c \
        | wc -l | tr -d ' '
}

require_parts() {
    local name=$1
    if [ "$(nonempty_part_count "$name")" -lt 1 ]; then
        die "no non-empty $name/part-* file was downloaded; cannot analyze"
    fi
}

for d in job1_counts job2_params job3_probs final; do
    download_output "$d"
done

# Job 4 needs the counts (analyzer join) and Job 3 the parameters; both must be real.
require_parts job1_counts
require_parts job3_probs
require_parts final

# An incomplete sync would otherwise silently analyze a partial knowledge base.
if ! s3_final_listing=$(aws s3 ls "$run_s3/final/"); then
    die "could not list $run_s3/final/ to verify the download"
fi
s3_part_count=$(printf '%s\n' "$s3_final_listing" | grep -c ' part-' || true)
local_final_count=$(part_count final)
if [ "$local_final_count" -lt "$s3_part_count" ]; then
    die "downloaded $local_final_count of $s3_part_count final/part-* files from $run_s3/final/"
fi

echo "[analyze]"
analyze_args=(--dir "$out" --sample-count "$sample_count" --min-rows "$min_rows")
if [ -n "$seed" ]; then
    analyze_args+=(--seed "$seed")
fi
if [ "$skip_joint_check" = true ]; then
    analyze_args+=(--skip-joint-check)
fi
set +e
python3 "$SCRIPT_DIR/analyze-run.py" "${analyze_args[@]}"
analyze_status=$?
set -e
actual_seed=$(sed -n 's/^seed=//p' "$out/sample/sample-summary.txt" 2>/dev/null || true)
finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)
write_run_meta

if [ ! -f "$out/counters.txt" ] || ! grep -q '^Job 1$' "$out/counters.txt"; then
    echo "[error] counters.txt is missing a Job 1 counter block; statistics are required" >&2
    exit 1
fi
if [ "$step_failed" = true ]; then
    exit 1
fi
exit "$analyze_status"
