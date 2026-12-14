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
"""
import argparse
import glob
import gzip
import os
import random
import re
import sys
from collections import defaultdict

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


def load_final(directory):
    rows = []
    files = sorted(glob.glob(os.path.join(directory, "s3-output/final/part-*")))
    if not files:
        die(f"no final/part-* under {directory}/s3-output/final")
    for path in files:
        for line in read_lines(path).splitlines():
            if not line.strip():
                continue
            key, _, value = line.rpartition("\t")
            tokens = key.split(" ")
            if len(tokens) != 3:
                continue
            rows.append((tokens[0], tokens[1], tokens[2], float(value)))
    return rows


def load_counts(directory):
    """Return {(w1, w2, w3): (r0, r1)} for pairs or stripes Job 1 output."""
    counts = {}
    for path in sorted(glob.glob(os.path.join(directory, "s3-output/job1_counts/part-*"))):
        for line in read_lines(path).splitlines():
            if "\t" not in line:
                continue
            left, right = line.split("\t", 1)
            left_tokens = left.split(" ")
            if len(left_tokens) == 3 and re.fullmatch(r"\d+,\d+", right.strip()):
                r0, r1 = (int(x) for x in right.split(","))
                counts[(left_tokens[0], left_tokens[1], left_tokens[2])] = (r0, r1)
            elif len(left_tokens) == 2:
                prefix = left_tokens
                for entry in right.split(","):
                    parts = entry.split(":")
                    if len(parts) != 3:
                        continue
                    w3, r0, r1 = parts[0], int(parts[1]), int(parts[2])
                    counts[(prefix[0], prefix[1], w3)] = (r0, r1)
    return counts


def load_joint(directory):
    joint = {}
    for path in sorted(glob.glob(os.path.join(directory, "s3-output/job3_probs/part-*"))):
        for line in read_lines(path).splitlines():
            if not line.strip():
                continue
            key, _, value = line.rpartition("\t")
            tokens = key.split(" ")
            if len(tokens) == 3:
                joint[(tokens[0], tokens[1], tokens[2])] = float(value)
    return joint


def verify(rows, joint, out_path):
    lines = []
    prefixes = defaultdict(list)
    for w1, w2, w3, p in rows:
        prefixes[(w1, w2)].append((w3, p))

    ordered = [f"{w1} {w2}" for w1, w2, _, _ in rows]
    sorted_prefixes = ordered == sorted(ordered)
    lines.append(f"prefixes_ascending={sorted_prefixes}")

    per_prefix_sorted = True
    sums = []
    for (w1, w2), entries in prefixes.items():
        keys = [(p, w3) for w3, p in entries]
        if keys != sorted(keys, key=lambda x: (-x[0], x[1])):
            per_prefix_sorted = False
        sums.append(sum(p for _, p in entries))
    lines.append(f"probabilities_descending_within_prefix={per_prefix_sorted}")
    lines.append(f"prefix_count={len(prefixes)}")
    lines.append(f"row_count={len(rows)}")
    lines.append(f"prefix_sum_min={min(sums):.17g}")
    lines.append(f"prefix_sum_max={max(sums):.17g}")

    if joint:
        worst = 0.0
        for (w1, w2), entries in prefixes.items():
            joint_sum = sum(joint.get((w1, w2, w3), 0.0) for w3, _ in entries)
            if joint_sum <= 0:
                continue
            for w3, p in entries:
                expected = joint.get((w1, w2, w3), 0.0) / joint_sum
                worst = max(worst, abs(expected - p))
        lines.append(f"max_abs_error_final_vs_joint={worst:.3g}")
    else:
        lines.append("max_abs_error_final_vs_joint=missing job3_probs")

    lines.append(f"zero_probability_rows={sum(1 for *_, p in rows if p == 0.0)}")
    with open(out_path, "w") as fh:
        fh.write("\n".join(lines) + "\n")
    return lines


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
        lines.append(f"# warning: found {len(blocks)} counter blocks, expected 4")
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


def sample_prefixes(rows, counts, joint, directory, sample_count, min_rows, seed):
    by_prefix = defaultdict(list)
    for w1, w2, w3, prob in rows:
        by_prefix[(w1, w2)].append((w3, prob))

    qualifying = sorted(p for p, entries in by_prefix.items() if len(entries) >= min_rows)
    if not qualifying:
        summary = (
            f"seed={seed}\n"
            f"min_rows={min_rows}\n"
            "qualifying_prefixes=0\n"
            "sampled=0\n"
            "max_in_sample=<none>\n"
        )
        os.makedirs(os.path.join(directory, "sample"), exist_ok=True)
        with open(os.path.join(directory, "sample/sample-summary.txt"), "w") as fh:
            fh.write(summary)
        print(f"[analyze] no prefix has >= {min_rows} distinct w3; nothing sampled")
        return None, 0, 0

    rng = random.Random(seed)
    sampled = rng.sample(qualifying, min(sample_count, len(qualifying)))
    sampled.sort(key=lambda p: (-len(by_prefix[p]), p))

    sample_dir = os.path.join(directory, "sample")
    os.makedirs(sample_dir, exist_ok=True)

    with open(os.path.join(sample_dir, "sample-prefixes.tsv"), "w") as fh:
        fh.write("prefix\tdistinct_third_words\n")
        for prefix in sampled:
            fh.write(f"{prefix[0]} {prefix[1]}\t{len(by_prefix[prefix])}\n")

    with open(os.path.join(sample_dir, "sample-rows.tsv"), "w") as fh:
        fh.write("prefix\trank\tthird_word\tconditional_probability\tjoint_probability\tr0\tr1\n")
        for prefix in sampled:
            entries = by_prefix[prefix]
            for rank, (w3, prob) in enumerate(entries, start=1):
                r0, r1 = counts.get((prefix[0], prefix[1], w3), (-1, -1))
                jp = joint.get((prefix[0], prefix[1], w3))
                jp_text = "" if jp is None else f"{jp:.17g}"
                fh.write(
                    f"{prefix[0]} {prefix[1]}\t{rank}\t{w3}\t{prob:.17g}\t{jp_text}\t{r0}\t{r1}\n"
                )

    with open(os.path.join(sample_dir, "top5.tsv"), "w") as fh:
        fh.write("prefix\trank\tthird_word\tconditional_probability\n")
        for prefix in sampled:
            for rank, (w3, prob) in enumerate(by_prefix[prefix][:5], start=1):
                fh.write(f"{prefix[0]} {prefix[1]}\t{rank}\t{w3}\t{prob:.17g}\n")

    winner = sampled[0]
    winner_entries = by_prefix[winner]
    with open(os.path.join(sample_dir, "max-prefix.txt"), "w") as fh:
        fh.write(f"prefix={winner[0]} {winner[1]}\n")
        fh.write(f"distinct_third_words={len(winner_entries)}\n")
        fh.write("rank\tthird_word\tconditional_probability\tjoint_probability\tr0\tr1\n")
        for rank, (w3, prob) in enumerate(winner_entries, start=1):
            r0, r1 = counts.get((winner[0], winner[1], w3), (-1, -1))
            jp = joint.get((winner[0], winner[1], w3))
            fh.write(
                f"{rank}\t{w3}\t{prob:.17g}\t{'' if jp is None else format(jp, '.17g')}\t{r0}\t{r1}\n"
            )

    global_winner = max(by_prefix, key=lambda p: (len(by_prefix[p]), p))
    seed_used = seed
    with open(os.path.join(sample_dir, "sample-summary.txt"), "w") as fh:
        fh.write(f"seed={seed_used}\n")
        fh.write(f"min_rows={min_rows}\n")
        fh.write(f"qualifying_prefixes={len(qualifying)}\n")
        fh.write(f"requested={sample_count}\n")
        fh.write(f"sampled={len(sampled)}\n")
        fh.write(f"max_in_sample={winner[0]} {winner[1]} ({len(winner_entries)} third words)\n")
        fh.write(
            f"global_max={global_winner[0]} {global_winner[1]} "
            f"({len(by_prefix[global_winner])} third words)\n"
        )
    return winner, len(winner_entries), len(qualifying)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dir", required=True, help="downloaded run directory")
    parser.add_argument("--seed", type=int, default=None, help="sampling seed (default: random)")
    parser.add_argument("--sample-count", type=int, default=100)
    parser.add_argument("--min-rows", type=int, default=5)
    args = parser.parse_args()

    directory = os.path.abspath(args.dir)
    if not os.path.isdir(directory):
        die(f"not a directory: {directory}")

    seed = args.seed
    if seed is None:
        seed = random.SystemRandom().randrange(2**32)
    print(f"[analyze] dir={directory}")
    print(f"[analyze] sample seed={seed}")

    meta = read_run_meta(directory)
    stdout_text = read_glob(os.path.join(directory, "logs/stdout*"))
    stdout_values = parse_stdout(stdout_text)
    syslog_text = read_glob(os.path.join(directory, "logs/syslog*"))
    blocks = parse_counters(syslog_text)

    rows = load_final(directory)
    if not rows:
        die("final output is empty")
    counts = load_counts(directory)
    joint = load_joint(directory)

    counters_path = write_counters(directory, meta, stdout_values, blocks)
    verification_path = os.path.join(directory, "verification.txt")
    verification = verify(rows, joint, verification_path)
    winner, winner_rows, qualifying = sample_prefixes(
        rows, counts, joint, directory, args.sample_count, args.min_rows, seed
    )

    print(
        f"[analyze] final rows={len(rows)} prefixes="
        f"{len({(w1, w2) for w1, w2, _, _ in rows})}"
    )
    print(
        f"[analyze] counter blocks={len(blocks)}; wrote {counters_path}"
    )
    for line in verification:
        print(f"[analyze] {line}")
    if winner:
        print(
            f"[analyze] sampled {min(args.sample_count, qualifying)} of {qualifying} "
            f"qualifying prefixes (>= {args.min_rows} distinct w3)"
        )
        print(
            f"[analyze] largest in sample: {winner[0]} {winner[1]} "
            f"with {winner_rows} distinct third words"
        )
    print(f"[analyze] sample dir: {os.path.join(directory, 'sample')}")


if __name__ == "__main__":
    main()
