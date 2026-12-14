#!/usr/bin/env python3
"""Extract the assignment-2 evidence from one downloaded EMR run directory.

Input layout (produced by scripts/run-emr-config.sh):
  <dir>/launch.log
  <dir>/logs/stdout.gz, syslog.gz, ...
  <dir>/s3-output/{job1_counts,job2_params,job3_probs,final}/part-*

Output layout written next to it:
  <dir>/counters.txt          curated per-job Hadoop counters (4-way statistics)
  <dir>/counters-all.tsv      every parsed counter (job, counter, value)
  <dir>/verification.txt      sort order, per-prefix sums, final-vs-joint check
  <dir>/sample/sample-prefixes.tsv
  <dir>/sample/sample-rows.tsv
  <dir>/sample/max-prefix.txt          sampled prefix with the most distinct w3
  <dir>/sample/top5.tsv                top-5 w3 per sampled prefix
  <dir>/sample/sample-summary.txt

Usage: analyze-run.py --dir DIR [--seed N] [--sample-count 100] [--min-rows 5]
       [--skip-joint-check]  Skip an additional full job3_probs scan on very large
       runs; this saves I/O but disables the final-vs-joint probability cross-check.

The run fails (non-zero exit) when final prefixes are not ascending, probabilities
are not sorted descending within a prefix, any prefix probability sum violates 1.0,
any final or joint probability is non-finite (NaN/Inf), or (unless
--skip-joint-check) job3_probs is missing/empty or the final-vs-joint conditional
probabilities differ by more than JOINT_TOLERANCE = 1e-12.
"""
import argparse
import glob
import gzip
import math
import os
import random
import re
import sys

JOBS = ["Job 1", "Job 2", "Job 3", "Job 4"]
CURATED = [
    "Map input records",
    "Map output records",
    "Map output bytes",
    "Combine input records",
    "Combine output records",
    "Reduce input groups",
    "Reduce input records",
    "Reduce output records",
    "Reduce shuffle bytes",
    "Spilled Records",
]
PREFIX_SUM_TOLERANCE = 1e-9
JOINT_TOLERANCE = 1e-12


def die(msg):
    print(f"[error] {msg}", file=sys.stderr)
    sys.exit(2)


def open_text(path):
    if path.endswith(".gz"):
        return gzip.open(path, "rt", errors="replace")
    return open(path, "r", errors="replace")


def read_glob(pattern):
    return "".join(read_lines(p) for p in sorted(glob.glob(pattern)))


def read_lines(path):
    try:
        with open_text(path) as fh:
            return fh.read()
    except OSError:
        return ""


def part_files(directory, subdir):
    base = os.path.join(directory, "s3-output", subdir)
    paths = sorted(glob.glob(os.path.join(base, "part-*")))
    return [p for p in paths if os.path.basename(p).startswith("part-")
            and not os.path.basename(p).startswith(".")
            and os.path.isfile(p) and os.path.getsize(p) > 0]


def iter_final_rows(directory):
    for path in part_files(directory, "final"):
        with open_text(path) as fh:
            for line in fh:
                if not line.strip():
                    continue
                key, sep, value = line.rstrip("\n").rpartition("\t")
                tokens = key.split(" ")
                if sep and len(tokens) == 3:
                    yield (tokens[0], tokens[1]), tokens[2], float(value)


def parse_counters(text):
    """Parse the 'Counters: N' dumps Hadoop prints for each job."""
    blocks, cur = [], None
    for line in text.splitlines():
        if re.search(r"Counters:\s*\d+\s*$", line):
            if cur is not None:
                blocks.append(cur)
            cur = {}
            continue
        if cur is None:
            continue
        if line[:1] in (" ", "\t"):
            if "=" in line:
                key, value = line.strip().split("=", 1)
                cur[key.strip()] = value.strip()
        else:
            blocks.append(cur)
            cur = None
    if cur is not None:
        blocks.append(cur)
    return blocks


def read_run_meta(directory):
    meta = {}
    path = os.path.join(directory, "run.txt")
    if os.path.exists(path):
        for line in read_lines(path).splitlines():
            if "=" in line:
                key, value = line.split("=", 1)
                meta[key.strip()] = value.strip()
    return meta


def parse_stdout(text):
    out = {"N0": None, "N1": None, "N": None, "skipped": None, "impl": None}
    m = re.search(r"N0 = (\d+), N1 = (\d+), N = (\d+)", text)
    if m:
        out["N0"], out["N1"], out["N"] = (int(x) for x in m.groups())
    m = re.search(r"Skipped 0/0 trigrams = (\d+)", text)
    if m:
        out["skipped"] = int(m.group(1))
    m = re.search(r"^impl = (\w+)$", text, re.MULTILINE)
    if m:
        out["impl"] = m.group(1)
    return out


def scan_final(directory, sample_count, min_rows, seed):
    """Verify sorted output in one pass; retain only reservoir-sampled prefixes."""
    files = part_files(directory, "final")
    if not files:
        die(f"no non-empty final/part-* under {directory}/s3-output/final")

    rng = random.Random(seed)
    sampled = []
    qualifying_count = row_count = prefix_count = zero_rows = sum_violations = 0
    non_finite_rows = 0
    ascending = within_sorted = True
    sum_min = sum_max = None
    previous_prefix = previous_w3 = None
    previous_probability = None
    current_prefix = None
    current_rows = 0
    current_sum = 0.0
    global_max = None
    global_max_rows = 0

    def finish_prefix(prefix, count, probability_sum):
        nonlocal prefix_count, sum_min, sum_max, sum_violations
        nonlocal qualifying_count, sampled, global_max, global_max_rows
        prefix_count += 1
        sum_min = probability_sum if sum_min is None else min(sum_min, probability_sum)
        sum_max = probability_sum if sum_max is None else max(sum_max, probability_sum)
        # abs(nan - 1.0) > tolerance is False, so a NaN sum needs an explicit check.
        if not math.isfinite(probability_sum) \
                or abs(probability_sum - 1.0) > PREFIX_SUM_TOLERANCE:
            sum_violations += 1
        if global_max is None or (count, prefix) > (global_max_rows, global_max):
            global_max, global_max_rows = prefix, count
        if count >= min_rows:
            qualifying_count += 1
            item = (prefix, count)
            if len(sampled) < sample_count:
                sampled.append(item)
            elif sample_count:
                slot = rng.randrange(qualifying_count)
                if slot < sample_count:
                    sampled[slot] = item

    for prefix, w3, probability in iter_final_rows(directory):
        row_count += 1
        if not math.isfinite(probability):
            non_finite_rows += 1
        if probability == 0.0:
            zero_rows += 1
        if current_prefix is None:
            current_prefix = prefix
        elif prefix != current_prefix:
            finish_prefix(current_prefix, current_rows, current_sum)
            if prefix < current_prefix:
                ascending = False
            current_prefix, current_rows, current_sum = prefix, 0, 0.0
            previous_w3 = previous_probability = None
        if previous_prefix is not None and prefix < previous_prefix:
            ascending = False
        if prefix == current_prefix and previous_w3 is not None:
            if probability > previous_probability or (
                    probability == previous_probability and w3 < previous_w3):
                within_sorted = False
        current_rows += 1
        current_sum += probability
        previous_prefix = prefix
        previous_w3 = w3
        previous_probability = probability

    if current_prefix is not None:
        finish_prefix(current_prefix, current_rows, current_sum)
    if not row_count:
        die("final output is empty")

    sampled.sort(key=lambda item: (-item[1], item[0]))
    sample_prefixes = [prefix for prefix, _ in sampled]
    stats = {
        "prefixes_ascending": ascending,
        "probabilities_descending_within_prefix": within_sorted,
        "prefix_count": prefix_count,
        "row_count": row_count,
        "prefix_sum_min": sum_min,
        "prefix_sum_max": sum_max,
        "prefix_sum_violations": sum_violations,
        "zero_probability_rows": zero_rows,
        "non_finite_probability_rows": non_finite_rows,
        "qualifying_prefix_count": qualifying_count,
        "global_max": global_max,
        "global_max_rows": global_max_rows,
    }
    return stats, sampled


def load_sample_rows(directory, sampled):
    """Read only final rows belonging to the selected prefixes."""
    rows = {prefix: [] for prefix, _ in sampled}
    if not rows:
        return rows
    for prefix, w3, probability in iter_final_rows(directory):
        if prefix in rows:
            rows[prefix].append((w3, probability))
    return rows


def load_counts(directory, sampled_prefixes):
    """Return counts only for selected prefixes in pairs or stripes Job 1 output."""
    counts = {}
    wanted = set(sampled_prefixes)
    if not wanted:
        return counts
    for path in part_files(directory, "job1_counts"):
        with open_text(path) as fh:
            for line in fh:
                if "\t" not in line:
                    continue
                left, right = line.rstrip("\n").split("\t", 1)
                left_tokens = left.split(" ")
                if len(left_tokens) == 3:
                    prefix = (left_tokens[0], left_tokens[1])
                    if prefix in wanted and re.fullmatch(r"\d+,\d+", right.strip()):
                        r0, r1 = (int(x) for x in right.split(","))
                        counts[(prefix[0], prefix[1], left_tokens[2])] = (r0, r1)
                elif len(left_tokens) == 2:
                    prefix = (left_tokens[0], left_tokens[1])
                    if prefix not in wanted:
                        continue
                    for entry in right.split(","):
                        parts = entry.split(":")
                        if len(parts) == 3:
                            counts[(prefix[0], prefix[1], parts[0])] = (
                                int(parts[1]), int(parts[2]))
    return counts


def load_joint(directory, sampled_prefixes):
    """Stream job3_probs once, retaining joint values only for selected prefixes."""
    wanted = set(sampled_prefixes)
    joint = {}
    files = part_files(directory, "job3_probs")
    if not files:
        return joint, False
    if not wanted:
        return joint, True
    for path in files:
        with open_text(path) as fh:
            for line in fh:
                if not line.strip():
                    continue
                key, sep, value = line.rstrip("\n").rpartition("\t")
                tokens = key.split(" ")
                if sep and len(tokens) == 3 and (tokens[0], tokens[1]) in wanted:
                    joint[(tokens[0], tokens[1], tokens[2])] = float(value)
    return joint, True


def verify(stats, sampled_rows, joint, joint_present, skip_joint, out_path):
    """Write verification.txt and return (lines, joint_failure).

    joint_failure is None when the final-vs-joint cross-check passed or was skipped,
    otherwise a message describing why it failed.
    """
    lines = [
        f"prefixes_ascending={stats['prefixes_ascending']}",
        f"probabilities_descending_within_prefix={stats['probabilities_descending_within_prefix']}",
        f"prefix_count={stats['prefix_count']}",
        f"row_count={stats['row_count']}",
        f"prefix_sum_min={stats['prefix_sum_min']:.17g}",
        f"prefix_sum_max={stats['prefix_sum_max']:.17g}",
        f"prefix_sum_tolerance={PREFIX_SUM_TOLERANCE:.1g}",
        f"prefix_sum_violations={stats['prefix_sum_violations']}",
    ]
    joint_failure = None
    if skip_joint:
        lines.append("max_abs_error_final_vs_joint=skipped (--skip-joint-check)")
    elif not joint_present:
        lines.append("max_abs_error_final_vs_joint=missing job3_probs")
        joint_failure = "job3_probs is missing or empty; the final-vs-joint check cannot run"
    elif not sampled_rows:
        lines.append("max_abs_error_final_vs_joint=no sampled prefixes")
    else:
        joint_sums = {}
        non_finite = any(not math.isfinite(p) for p in joint.values())
        for (w1, w2, _), probability in joint.items():
            prefix = (w1, w2)
            joint_sums[prefix] = joint_sums.get(prefix, 0.0) + probability
        worst = 0.0
        for prefix, entries in sampled_rows.items():
            total = joint_sums.get(prefix, 0.0)
            if not math.isfinite(total):
                non_finite = True
            for w3, probability in entries:
                value = joint.get((prefix[0], prefix[1], w3), 0.0)
                expected = value / total if total > 0 else 0.0
                if not math.isfinite(expected) or not math.isfinite(probability):
                    non_finite = True
                    continue
                worst = max(worst, abs(expected - probability))
        if non_finite:
            worst = float("inf")
        lines.append(f"max_abs_error_final_vs_joint={worst:.3g}")
        lines.append(f"joint_tolerance={JOINT_TOLERANCE:.1g}")
        if non_finite:
            joint_failure = "non-finite (NaN/Inf) probability in final/ or job3_probs/"
        elif worst > JOINT_TOLERANCE:
            joint_failure = (f"max_abs_error_final_vs_joint={worst:.3g} exceeds "
                             f"tolerance {JOINT_TOLERANCE:.1g}")
    lines.append(f"zero_probability_rows={stats['zero_probability_rows']}")
    lines.append(f"non_finite_probability_rows={stats['non_finite_probability_rows']}")
    with open(out_path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    return lines, joint_failure


def write_counters(directory, meta, stdout_values, blocks):
    curated_path = os.path.join(directory, "counters.txt")
    all_path = os.path.join(directory, "counters-all.tsv")
    with open(all_path, "w") as fh:
        fh.write("job\tcounter\tvalue\n")
        for job_index, block in enumerate(blocks):
            job = JOBS[job_index] if job_index < len(JOBS) else f"Job {job_index + 1}"
            for key, value in block.items():
                fh.write(f"{job}\t{key}\t{value}\n")

    lines = [
        f"run: {os.path.basename(os.path.normpath(directory))}",
        f"impl: {meta.get('impl', stdout_values.get('impl') or '?')}",
        f"use.combiner: {meta.get('combiner', '?')}",
        f"sample.percent: {meta.get('percent', '?')}",
        f"cluster: {meta.get('cluster', '?')}",
        f"step: {meta.get('step', '?')}",
        f"input: {meta.get('input', '?')}",
        f"N0 = {stdout_values['N0']}, N1 = {stdout_values['N1']}, N = {stdout_values['N']}",
        f"Skipped 0/0 trigrams = {stdout_values['skipped']}",
        "",
    ]
    if len(blocks) != len(JOBS):
        warning = f"found {len(blocks)} counter blocks, expected 4"
        lines.append(f"# warning: {warning}")
        print(f"[analyze] WARNING {warning}", file=sys.stderr)
        lines.append("")
    for job_index, block in enumerate(blocks):
        job = JOBS[job_index] if job_index < len(JOBS) else f"Job {job_index + 1}"
        lines.append(job)
        for key in CURATED:
            if key in block:
                lines.append(f"  {key:<24} = {block[key]}")
        lines.append("")
    with open(curated_path, "w") as fh:
        fh.write("\n".join(lines))
    return curated_path


def write_sample(directory, sampled, sampled_rows, counts, joint, seed,
                 requested_count, min_rows, qualifying_count, stats):
    sample_dir = os.path.join(directory, "sample")
    os.makedirs(sample_dir, exist_ok=True)
    summary_path = os.path.join(sample_dir, "sample-summary.txt")
    if not sampled:
        summary = (
            f"seed={seed}\nmin_rows={min_rows}\nqualifying_prefixes={qualifying_count}\n"
            f"requested={requested_count}\nsampled=0\nmax_in_sample=<none>\n"
        )
        with open(summary_path, "w") as fh:
            fh.write(summary)
        print(f"[analyze] no prefix has >= {min_rows} distinct w3; nothing sampled")
        return None, 0

    with open(os.path.join(sample_dir, "sample-prefixes.tsv"), "w") as fh:
        fh.write("prefix\tdistinct_third_words\n")
        for prefix, count in sampled:
            fh.write(f"{prefix[0]} {prefix[1]}\t{count}\n")

    with open(os.path.join(sample_dir, "sample-rows.tsv"), "w") as fh:
        fh.write("prefix\trank\tthird_word\tconditional_probability\tjoint_probability\tr0\tr1\n")
        for prefix, _ in sampled:
            for rank, (w3, probability) in enumerate(sampled_rows[prefix], start=1):
                r0, r1 = counts.get((prefix[0], prefix[1], w3), (-1, -1))
                jp = joint.get((prefix[0], prefix[1], w3))
                jp_text = "" if jp is None else f"{jp:.17g}"
                fh.write(f"{prefix[0]} {prefix[1]}\t{rank}\t{w3}\t{probability:.17g}\t{jp_text}\t{r0}\t{r1}\n")

    with open(os.path.join(sample_dir, "top5.tsv"), "w") as fh:
        fh.write("prefix\trank\tthird_word\tconditional_probability\n")
        for prefix, _ in sampled:
            for rank, (w3, probability) in enumerate(sampled_rows[prefix][:5], start=1):
                fh.write(f"{prefix[0]} {prefix[1]}\t{rank}\t{w3}\t{probability:.17g}\n")

    winner, winner_count = sampled[0]
    with open(os.path.join(sample_dir, "max-prefix.txt"), "w") as fh:
        fh.write(f"prefix={winner[0]} {winner[1]}\n")
        fh.write(f"distinct_third_words={winner_count}\n")
        fh.write("rank\tthird_word\tconditional_probability\tjoint_probability\tr0\tr1\n")
        for rank, (w3, probability) in enumerate(sampled_rows[winner], start=1):
            r0, r1 = counts.get((winner[0], winner[1], w3), (-1, -1))
            jp = joint.get((winner[0], winner[1], w3))
            fh.write(f"{rank}\t{w3}\t{probability:.17g}\t{'' if jp is None else format(jp, '.17g')}\t{r0}\t{r1}\n")

    global_prefix = stats["global_max"]
    global_count = stats["global_max_rows"]
    with open(summary_path, "w") as fh:
        fh.write(f"seed={seed}\nmin_rows={min_rows}\n")
        fh.write(f"qualifying_prefixes={qualifying_count}\nrequested={requested_count}\n")
        fh.write(f"sampled={len(sampled)}\n")
        fh.write(f"max_in_sample={winner[0]} {winner[1]} ({winner_count} third words)\n")
        fh.write(f"global_max={global_prefix[0]} {global_prefix[1]} ({global_count} third words)\n")
    return winner, winner_count


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", required=True, help="downloaded run directory")
    parser.add_argument("--seed", type=int, default=None, help="sampling seed (default: random)")
    parser.add_argument("--sample-count", type=int, default=100)
    parser.add_argument("--min-rows", type=int, default=5)
    parser.add_argument("--skip-joint-check", action="store_true",
                        help="skip the job3_probs scan on very large runs")
    args = parser.parse_args()
    if args.sample_count < 1 or args.min_rows < 1:
        die("--sample-count and --min-rows must be >= 1")

    directory = os.path.abspath(args.dir)
    if not os.path.isdir(directory):
        die(f"not a directory: {directory}")
    seed = args.seed if args.seed is not None else random.SystemRandom().randrange(2**32)
    print(f"[analyze] dir={directory}")
    print(f"[analyze] sample seed={seed}")

    meta = read_run_meta(directory)
    stdout_values = parse_stdout(read_glob(os.path.join(directory, "logs/stdout*")))
    blocks = parse_counters(read_glob(os.path.join(directory, "logs/syslog*")))
    stats, sampled = scan_final(directory, args.sample_count, args.min_rows, seed)
    sampled_rows = load_sample_rows(directory, sampled)
    sampled_prefixes = [prefix for prefix, _ in sampled]
    counts = load_counts(directory, sampled_prefixes)
    if args.skip_joint_check:
        joint, joint_present = {}, False
    else:
        joint, joint_present = load_joint(directory, sampled_prefixes)

    counters_path = write_counters(directory, meta, stdout_values, blocks)
    verification_path = os.path.join(directory, "verification.txt")
    verification, joint_failure = verify(stats, sampled_rows, joint, joint_present,
                                         args.skip_joint_check, verification_path)
    winner, winner_rows = write_sample(
        directory, sampled, sampled_rows, counts, joint, seed, args.sample_count,
        args.min_rows, stats["qualifying_prefix_count"], stats)

    print(f"[analyze] final rows={stats['row_count']} prefixes={stats['prefix_count']}")
    print(f"[analyze] counter blocks={len(blocks)}; wrote {counters_path}")
    for line in verification:
        print(f"[analyze] {line}")
    if winner:
        print(f"[analyze] sampled {len(sampled)} of {stats['qualifying_prefix_count']} "
              f"qualifying prefixes (>= {args.min_rows} distinct w3)")
        print(f"[analyze] largest in sample: {winner[0]} {winner[1]} "
              f"with {winner_rows} distinct third words")
    print(f"[analyze] sample dir: {os.path.join(directory, 'sample')}")

    failures = []
    if not stats["prefixes_ascending"]:
        failures.append("prefixes_ascending=False")
    if not stats["probabilities_descending_within_prefix"]:
        failures.append("probabilities_descending_within_prefix=False")
    if stats["prefix_sum_violations"] > 0:
        failures.append(f"prefix_sum_violations={stats['prefix_sum_violations']}")
    if stats["non_finite_probability_rows"] > 0:
        failures.append(
            f"non_finite_probability_rows={stats['non_finite_probability_rows']}")
    if joint_failure:
        failures.append(joint_failure)
    for failure in failures:
        print(f"[analyze] FAIL {failure}", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
