# DSP Assignment 2 — Knowledge-base for Word Prediction

Distributed trigram probabilities over the Google Books English 3-gram corpus using
Jelinek–Mercer deleted estimation on AWS EMR (Hadoop 2.6.0 MapReduce).

- **Team:** `<name> (<id>, <username>)`, `<name> (<id>, <username>)`
- **Specs:** `assignment-2.md` (original brief), `ASSIGNMENT_SPEC_ADDENDUM.md` (single source of truth; the former v2 addendum is folded in and removed)

## Environment

| Piece | Version |
|---|---|
| JDK | **8** (Eclipse Temurin in the devcontainer; EMR runs Corretto 8) |
| Maven | 3.9.9 |
| Hadoop | **2.6.0** (`provided`; supplied by EMR at runtime) |
| AWS SDK | v1 (`aws-java-sdk-emr`, `aws-java-sdk-s3`, `aws-java-sdk-sts`) |

Local development needs **no Hadoop installation and no daemons**: jobs run in-process
through `LocalJobRunner`, and LZO SequenceFiles are read only on EMR. Open the repo in
the devcontainer (`.devcontainer/`) for the exact JDK 8 + Maven toolchain, or use any
JDK 8. On a newer JDK, add `-Denforcer.skip=true` to the Maven commands.

```bash
mvn -q -DskipTests package                 # target/dsp-assignment-2-1.0-SNAPSHOT.jar
mvn -Denforcer.skip=true test              # full JUnit suite (JDK 8 or newer)
mvn test -Dtest=LocalJobRunnerSmokeTest    # in-process MapReduce smoke test
```

`EMRDriverTest.mainRuns` is not part of local verification: it calls `EMRDriver.main`, which needs
valid AWS credentials and launches a real (billed) EMR job flow.

## AWS credentials: `~/.aws/credentials`

`EMRDriver` uses the AWS SDK default provider chain, so credentials come from the standard
shared file — there is no `.env` and no key in the repo.

1. Create a profile in `~/.aws/credentials` (the default chain uses `[default]` unless
   `AWS_PROFILE` is set):

   ```ini
   [default]
   aws_access_key_id = ...
   aws_secret_access_key = ...
   # optional, for temporary/SSO/lab credentials:
   aws_session_token = ...
   ```

   `aws configure` writes this for you. Temporary credentials expire: refresh them before
   a run, otherwise the launcher fails with `InvalidClientTokenId`.

2. The S3 bucket name is derived at runtime from the caller's AWS account id:
   `dsp-assignment-2-<12-digit-account-id>`. `EMRDriver` creates it if it does not exist
   and uploads the shaded jar and `eng-stopwords.txt`.

3. Verify credentials without launching anything:

   ```bash
   aws sts get-caller-identity
   mvn -q -DskipTests package
   ```

Ground rules: never commit a key in any file; never log the secret; minimum IAM is EMR
full access + S3 on the derived bucket + EC2 describe/create + `iam:PassRole`; set a
billing alarm first — `m4.large` is not in the free tier.

## EMR

`EMRDriver` submits one `pipeline` step (the shaded jar's manifest main class is
`com.dsp.Pipeline`), prints the cluster id and output prefix, and exits. It does not
wait; follow it with `aws emr describe-cluster`, `aws emr list-steps`, or
`aws emr wait step-complete --cluster-id <id> --step-id <id>`.

Defaults: `us-east-1`, release `emr-5.36.0`, instance groups `Master` (1 x `m4.large`) and
`Core` (8 x `m4.large`, each with a 100 GiB gp2 EBS volume), key pair `vockey`, service
role `EMR_DefaultRole`, job-flow role `EMR_EC2_DefaultRole`, the full corpus. Each step
runs with snappy-compressed map output and per-node memory/sort settings (`EMRDriver.TUNING_ARGS`).

| Flag | Meaning |
|---|---|
| `--input=URI` | Override the input (a text file or a SequenceFile slice) |
| `--percent=N` | `sample.percent` (mapper-side hash filter; does not reduce input scan) |
| `--release=LABEL` | Release label (default `emr-5.36.0`; `emr-6.15.0` also works) |
| `--service-role=ROLE`, `--job-flow-role=ROLE` | IAM roles; use `LabRole` if the EMR defaults are absent |
| `--az=AZ` | Pin an availability zone (default: let EMR choose) |
| `--ec2-key=NAME` | EC2 key pair for SSH (default `vockey`) |
| `--instance-count=N`, `--instance-type=T` | Cluster shape (default 9 x `m4.large` = 1 master + 8 core; `instance-count` includes the master) |
| `--ebs-gb=N` | gp2 volume size per core node, `>= 32` (default `100`) |
| `--bucket=NAME` | Output bucket (default `dsp-assignment-2-<account-id>`) |
| `--dry-run` | Print the `RunJobFlowRequest` without calling AWS |

`emr-5.36.0` runs Hadoop 2.10.1, not 2.6.0; the assignment allows another version. Avoid
`emr-7.x` (JDK 17). The full corpus is one ~122 GB LZO SequenceFile, so a small run needs
a block-aligned slice, not a byte prefix: the first 64 MB contains only punctuation-first
trigrams (`! ! Am`), which Job 1 filters, yielding `N = 0`. Use
`scripts/make-corpus-slice.py` to build a valid slice from an alphabetic region, then pass
it with `--input`. Slice runs are reported by the run wrapper under its `--out-root`
directory (default `lab-run/`) together with the counters, verification and samples.
For scale: a 64 MiB slice yields `N = 824,440`; a 1% slice (10 x 116 MiB) yields
`N = 3,449,447`.

## Running the pipeline

`Pipeline` chains Jobs 1–4 in one command; all three arguments are required:

```bash
hadoop jar target/dsp-assignment-2-1.0-SNAPSHOT.jar com.dsp.Pipeline <input> <output> <stopwords>
```

Configuration keys (`-Dkey=value`):

| Key | Default | Meaning |
|---|---|---|
| `impl.style` | `pairs` | `pairs` \| `stripes`: selects the Job 1, Job 2 and Job 4 variants |
| `use.combiner` | `true` | Toggles the local combiner aggregation in Jobs 1–2 |
| `sample.percent` | `100` | Keeps a fixed share of trigrams, selected by hash of the trigram text (for scaled-down runs) |
| `job2.buckets` | `1` | **Stripes-only** Job 2 shuffle bucket count: the shuffle key is `bucket = key mod buckets`, where key is `r0`, `r1` or (two-sided trigrams) `r0+r1`. Independent of the reducer count (the default hash partitioner still applies); validated `>= 1`. Set it roughly to the reducer count for balanced reducers |
| `input.format` | `sequence` | `sequence` for the S3 LZO SequenceFiles, `text` for plain-text local samples |
| `params.path` | unset | Path to a precomputed Job 2 parameter table; when set, Job 2 is skipped and the table is read from this path |

Output layout under `<output>`:

| Directory | Content |
|---|---|
| `job1_counts/` | `w1 w2 w3 \t r0,r1` (pairs mode) or stripe lines `w1 w2 \t w3:r0:r1,...` (stripes mode) |
| `job2_params/` | Parameter rows: `r \t N0,N1,T01,T10` (one row per frequency `r`; skipped when `params.path` is set) |
| `job3_probs/` | Joint deleted-estimation probabilities: `w1 w2 w3 \t P_del(w1 w2 w3)`. Job 3 is map-only, so files are `part-m-*` |
| `final/` | Deliverable: conditional probabilities `w1 w2 w3 \t P(w3 \| w1 w2)`, sorted by prefix `w1 w2` ascending, then probability descending |

**Probability contract.** The deliverable in `final/` is the conditional
`P(w3 \| w1 w2)`. Job 3 emits the joint `P_del(w1 w2 w3)` into `job3_probs`; Job 4 groups
by prefix, divides each trigram by the prefix sum of the joint probabilities, and writes
the result to `final/`. Invariant: for every prefix `(w1, w2)`, the emitted probabilities
of all `w3` sum to 1 — over the trigrams emitted for that prefix; trigrams skipped by the
0/0 rule in Job 3 have no defined probability and are excluded from the sum. The joint
estimates remain inspectable in `job3_probs`. (The original spec, `assignment-2.md` line
72, names the output `P(w1w2w3)`; the conditional reading is the chosen interpretation —
see `ASSIGNMENT_SPEC_ADDENDUM.md` §6.)

**Fail-fast counters.** `MISSING_PARAMS` (a trigram's parameter row `r` is absent) and
`DUPLICATE_PARAMS` (two parameter rows for the same `r`; the first value is kept) are hard
errors: `Pipeline` exits non-zero if either is > 0. They and the other failure counters
(`BAD_PARAMS_LINE`, `BAD_TRIGRAM_LINE`, `ZERO_DENOMINATOR_PARAMS`) increment at most once
per map task, so a broken full run fails fast instead of doing one counter update per
record; only `> 0` is meaningful. `ZERO_PREFIX_SUM` in Job 4 counts prefixes whose joint
sum is ≤ 0; such prefixes are skipped. `ZERO_DENOMINATOR_TRIGRAMS` in Job 3 counts
trigrams skipped by the 0/0 rule per trigram — an expected per-record count, not an error.

Job 2 emits keys `r0` and `r1` per trigram, plus a zero marker at `r0+r1` only when both
halves are positive (a one-sided trigram already has that row).

## MapReduce design and memory assumptions

- **Job 1 (ingest, split, count).** Each input line goes to Part 0 or Part 1 by
  `hashCode(ngram + "\t" + year) & 1`; occurrences are summed per trigram (pairs) or per
  bigram prefix (stripes). The combiner mirrors the reducer, so the combiner is optional.
- **Job 2 (frequency statistics).** One trigram contributes at most three small records
  (`r0`, `r1`, and the two-sided marker). The stripes variant merges those records in
  memory per bucket before emitting them.
- **Job 3 (deleted estimation).** Map-only. Each mapper loads the tiny parameter table
  (`r -> N0, N1, T01, T10`, a few longs per distinct frequency — not a list of n-grams)
  and computes `P_del`; map output is written directly, with no join shuffle.
- **Job 4 (order + normalization).** Range-partitions on `w1` so concatenated
  `part-r-*` files are globally ordered; groups `(w1, w2)`, normalizes to
  `P(w3 | w1 w2)` and sorts by probability descending. Pairs uses order inversion (a
  `+inf` marker per trigram) so the reducer streams with **O(1) memory**; stripes keeps
  the `w3 -> probability` table for one prefix in memory.

Memory assumptions, as required by the brief:

- **No assumption** is made on mapper memory (no mapper buffers a group) or on reducer
  memory in **pairs** (Job 4 streams; Job 3 is map-only; Job 1/2 aggregate one key at a
  time).
- **Stripes** assumes only that the reducer can hold the `H_sum` table of **one prefix**
  (`w3 -> count/probability`) plus the small Job 2 bucket table.
- No job materializes a table mapping each frequency `r` to its **list of n-grams**;
  Job 2 holds only four counters per `r`.

The cost of order inversion is documented deliberately: Job 4 emits two map records per
trigram (a `+inf` total marker and the real record), the price of O(1) reducer memory in
pairs mode. Once Job 4 has many reducers this costs minutes, not hours.

**Sample evidence.** `samples/mock-3gram.tsv` in text mode, both `impl.style` values:
`N0 = 41`, `N1 = 11`, `N = 52` (ratio 3.7:1), and both modes produce identical `final/`
output with every prefix summing to 1. The sample is small, so this is recorded evidence,
not a balance guarantee; the hash split has no hard failure threshold.

## Four-way statistics and analysis runs

One wrapper per configuration (the wrapper fixes `impl.style` and `use.combiner`):

```bash
scripts/run-pairs-with-combiner.sh
scripts/run-pairs-without-combiner.sh
scripts/run-stripes-with-combiner.sh
scripts/run-stripes-without-combiner.sh
```

All flags are optional. The useful ones:

| Flag | Meaning |
|---|---|
| `--small` | **True ~5% load**: runs on block-aligned slices totalling ~5% of the corpus bytes (10 spread regions by default), with `sample.percent=100` |
| `--small-percent=P` | Percentage of the corpus bytes for `--small` (default 5); implies `--small` |
| `--small-regions=N` | Number of spread slices for `--small` (default 10) |
| `--small-input=URI` | Reuse a prebuilt slice file/directory and skip building |
| `--rebuild-small` | Rebuild the `--small` slices even if they already exist |
| `--percent=N` | Record-level `sample.percent` hash filter; **does not reduce the input scan** |
| `--input=URI` | Explicit slice/text input instead of the full corpus (not with `--small`) |
| `--out-root=DIR` | Local artifact root (default `lab-run`) |
| `--seed=N`, `--sample-count=N`, `--min-rows=N` | Random-prefix sampling controls (default: random seed, 100, 5) |
| `--dry-run` | Print the slice plan and `RunJobFlowRequest`; no AWS calls, no download |
| `--timeout-min=N` | Step wait limit (default 300, enough for the full run) |

`--small` is the load flag. It builds `N` block-aligned slices from spread offsets of the
122.3 GB corpus (5% ≈ 5,830 MiB, e.g. 10 × 583 MiB), uploads them under
`s3://<bucket>/lab-input/3gram-small-5pct-.../`, and passes that directory as the input.
`sample.percent` only filters records *after* they have been read, so it cannot shorten
the scan; that is why `--small` uses real slices. Do not combine `--small` with
`--percent=5` — the two multiply (~0.25% of the corpus).

A real run **rebuilds the jar and classpath first** (so the launcher and the cluster jar can
never diverge), submits with `EMRDriver`, waits for the `pipeline` step, then downloads
`job1_counts/`, `job2_params/`, `job3_probs/`, `final/`, and the step logs to
`<out-root>/<run>/`. It also writes:

- `counters.txt` / `counters-all.tsv` — Hadoop counters for Jobs 1–4 (the 4-way
  `MAP_OUTPUT_RECORDS` / `MAP_OUTPUT_BYTES` / `REDUCE_INPUT_GROUPS` statistics)
- `verification.txt` — sort order, per-prefix sums, final-vs-joint check
- `sample/sample-prefixes.tsv`, `sample/sample-rows.tsv` — 100 random prefixes with at
  least 5 distinct `w3`, plus all their rows (conditional, joint, `r0`, `r1`)
- `sample/max-prefix.txt` — the sampled prefix with the most distinct third words
- `sample/top5.tsv` — top-5 next words per sampled prefix (for the qualitative report)

`--dry-run` needs only a compiled `target/classes`; it is the safe way to inspect the
configuration without touching AWS.

### Statistics report (4-way)

Run all four wrappers on the same load (e.g. `--small --small-percent=5`) and collect from
each run's `counters.txt`:

| Config | Map output records | Map output bytes | Combine in/out records | Reduce input groups (distinct keys) | Reduce shuffle bytes |
|---|---|---|---|---|---|
| pairs + combiner | | | | | |
| pairs − combiner | | | | | |
| stripes + combiner | | | | | |
| stripes − combiner | | | | | |

`counters-all.tsv` has every counter, so other fields (spilled records, CPU time) can be
added; the curated file keeps the table above plus `Reduce input records` and
`Reduce output records`. The combiner rows are the "with/without local aggregation"
pair required by the brief.

### Qualitative analysis report (10 bigrams)

Each run writes `sample/top5.tsv` (100 random prefixes with at least 5 distinct `w3`,
top-5 each) and `sample/sample-rows.tsv` (all rows of those prefixes with the joint
probability and `r0`, `r1`). Pick 10 interesting prefixes from `top5.tsv` and judge the
ranking. `sample/max-prefix.txt` has the sampled prefix with the most distinct next words.

## Submission checklist

- [ ] sources (no jars)
- [ ] output knowledge base, or its S3 URI, in this README
- [ ] statistics report (pairs/stripes × combiner on/off)
- [ ] analysis report (10 bigrams, top-5 next words)
- [ ] README with names, IDs, usernames, run instructions, memory assumptions

Output knowledge base (fill in after the full run):
`s3://<bucket>/runs/<run>/final/`.
