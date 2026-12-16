# DSP Assignment 2 — Knowledge-base for Word Prediction

Distributed trigram probabilities over the Google Books English 3-gram corpus using
Jelinek–Mercer deleted estimation on AWS EMR (Hadoop 2.6.0 MapReduce).

- **Team:** `<name> (<id>, <username>)`, `Nir Bergman 322974635` — fill in before submission
- **Assignment brief:** `assignment-2.md`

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

No test launches an EMR cluster: `EMRDriver` is covered through `buildRequest` only
(`--dry-run`).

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
`Core` (7 x `m4.large`, each with a 100 GiB gp2 EBS volume), key pair `vockey`, service
role `EMR_DefaultRole`, job-flow role `EMR_EC2_DefaultRole`, the full corpus. Each step
runs with snappy-compressed map output and per-node memory/sort settings (`EMRDriver.TUNING_ARGS`).
The lab caps concurrent EC2 instances at 8, so the default cluster is 8 instances total
(1 master + 7 core); a 9th instance is terminated by the lab control plane.

| Flag | Meaning |
|---|---|
| `--input=URI` | Override the input (a text file or a SequenceFile slice) |
| `--percent=N` | `sample.percent` (mapper-side hash filter; does not reduce input scan) |
| `--release=LABEL` | Release label (default `emr-5.36.0`; `emr-6.15.0` also works) |
| `--service-role=ROLE`, `--job-flow-role=ROLE` | IAM roles; use `LabRole` if the EMR defaults are absent |
| `--az=AZ` | Pin an availability zone (default: let EMR choose) |
| `--ec2-key=NAME` | EC2 key pair for SSH (default `vockey`) |
| `--instance-count=N`, `--instance-type=T` | Cluster shape (default 8 x `m4.large` = 1 master + 7 core; `instance-count` includes the master) |
| `--ebs-gb=N` | gp2 volume size per core node, `>= 32` (default `100`) |
| `--bucket=NAME` | Output bucket (default `dsp-assignment-2-<account-id>`) |
| `--reducers=N` | `-Dreducers=N` for the step (default `2 x core nodes`; `0` keeps the Hadoop default) |
| `--dry-run` | Print the `RunJobFlowRequest` without calling AWS |

Invalid flags print the usage and exit with status 2; the step also runs with
`slowstart=0.8` (`mapreduce.job.reduce.slowstart.completedmaps`) so reducers start
before every map finishes on the large shuffle stages.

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

Directly from the build output (no jar, no cluster), with the classpath Maven resolves:

```bash
mvn -q -DskipTests package dependency:build-classpath -Dmdep.outputFile=target/cp.txt
java -cp target/classes:$(cat target/cp.txt) com.dsp.Pipeline \
  -Dinput.format=text -Dmapreduce.framework.name=local -Dfs.defaultFS=file:/// \
  "file://$PWD/samples/mock-3gram.tsv" "file:///tmp/pipeline-out" \
  "file://$PWD/samples/mock-stopwords.txt"

java -cp target/classes:$(cat target/cp.txt) com.dsp.EMRDriver pairs true --dry-run
java -cp target/classes:$(cat target/cp.txt) com.dsp.LzoPreflight s3://<bucket>/<corpus-path>
```

`samples/run-local.sh` does the packaging + classpath step and runs **both** Job 1
implementations with and without the combiner on `samples/mock-3gram.tsv`, printing the
counters; `com.dsp.LzoPreflight` (run on EMR) prints the SequenceFile key/value classes
and codec and reads one record, failing if the LZO codec is missing.

Configuration keys (`-Dkey=value`):

| Key | Default | Meaning |
|---|---|---|
| `impl.style` | `pairs` | `pairs` \| `stripes`: selects the Job 1 and Job 4 variants, the Job 2 variant (pairs counts records, stripes counts input stripes), and the Job 3 mapper (`pairs` reads `w1 w2 w3<TAB>r0,r1`, `stripes` reads `w1 w2<TAB>w3:r0:r1,...`) |
| `use.combiner` | `true` | Toggles the local combiner aggregation in **Jobs 1–2 only**; Job 4 always uses its own marker combiner |
| `sample.percent` | `100` | Keeps a fixed share of trigrams, selected by hash of the trigram text (for scaled-down runs); validated `1..100` |
| `reducers` | unset | `-Dreducers=N` sets the reduce task count of Jobs 1, 2 and 4 (`N >= 0`; unset/0 keeps the Hadoop default). `EMRDriver` passes `2 x core nodes` |
| `job2.buckets` | reducer count | **Stripes-only** Job 2 shuffle bucket count: the shuffle key is `bucket = key mod buckets`, where key is `r0`, `r1` or (two-sided trigrams) `r0+r1`. It defaults to the reducer count when `-Dreducers` is set, and an explicit `-Djob2.buckets` wins; validated `>= 1` |
| `input.format` | `sequence` | `sequence` for the S3 LZO SequenceFiles, `text` for plain-text local samples |
| `params.path` | unset | Path to a precomputed Job 2 parameter table; when set, Job 2 is skipped and the table is read from this path |

Output layout under `<output>`:

| Directory | Content |
|---|---|
| `job1_counts/` | `w1 w2 w3 \t r0,r1` (pairs mode) or stripe lines `w1 w2 \t w3:r0:r1,...` (stripes mode) |
| `job2_params/` | Parameter rows: `r \t N0,N1,T01,T10` (one row per frequency `r`; skipped when `params.path` is set) |
| `job3_probs/` | Joint deleted-estimation probabilities: `w1 w2 w3 \t P_del(w1 w2 w3)`. Job 3 is map-only, so files are `part-m-*` |
| `final/` | Deliverable: conditional probabilities `w1 w2 w3 \t P(w3 \| w1 w2)`, sorted by prefix `w1 w2` ascending, then probability descending; written as plain decimals (never exponent notation) |

**Probability contract.** The deliverable in `final/` is the conditional
`P(w3 \| w1 w2)`. Job 3 emits the joint `P_del(w1 w2 w3)` into `job3_probs`; Job 4 groups
by prefix, divides each trigram by the prefix sum of the joint probabilities, and writes
the result to `final/`. Invariant: for every prefix `(w1, w2)`, the emitted probabilities
of all `w3` sum to 1 — over the trigrams emitted for that prefix; trigrams skipped by the
0/0 rule in Job 3 have no defined probability and are excluded from the sum. `final/` can
contain **zero-probability rows**: a trigram whose joint estimate is 0 (or underflows to
0) keeps its row with probability 0, while a prefix whose joint sum is `<= 0` is dropped
entirely (counter `ZERO_PREFIX_SUM`). The joint estimates remain inspectable in
`job3_probs`. (The original spec, `assignment-2.md` line 72, names the output
`P(w1w2w3)`; the conditional reading is the chosen interpretation, following the
normalized example in the brief.)

**Fail-fast counters.** `Pipeline` exits non-zero when any of these is > 0:
`MISSING_PARAMS` (a trigram's parameter row `r` is absent), `DUPLICATE_PARAMS` (two
parameter rows for the same `r`; the first value is kept), `BAD_PARAMS_LINE` (a malformed
Job 2 parameter row), `BAD_TRIGRAM_LINE` (a malformed Job 1 trigram/stripe row read by
Job 2 or Job 3) and Job 4's `NON_ONE_TAB`, `NON_THREE_WORDS`, `NON_VALID_PROB` (a
malformed Job 3 output row). Several of them increment at most once per task (Job 3: once
per map task), so a broken full run fails fast instead of doing one counter update per
record; treat them as a signal, only `> 0` is meaningful. `ZERO_DENOMINATOR_PARAMS`
increments once per mapper task when the parameter table contains a row with
`N0 + N1 == 0` (a diagnostic signal, not a per-row count), while
`ZERO_DENOMINATOR_TRIGRAMS` counts the trigrams skipped by the 0/0 rule (per trigram) —
both are expected, not errors.

Job 2 emits keys `r0` and `r1` per trigram, plus a zero marker at `r0+r1` only when both
halves are positive (a one-sided trigram already has that row). The `r in {1,2,3}` keys
are hot — most types have a small frequency — so without the combiner one reducer (or one
bucket) can dominate the Job 2 shuffle; the combiner is what makes the statistics runs
balanced.

## MapReduce design and memory assumptions

- **Job 1 (ingest, split, count).** Each input line goes to Part 0 or Part 1 by
  `hashCode(ngram + "\t" + year) & 1`; occurrences are summed per trigram (pairs) or per
  bigram prefix (stripes). The combiner mirrors the reducer, so the combiner is optional.
- **Job 2 (frequency statistics).** One trigram contributes at most three small records
  (`r0`, `r1`, and the two-sided marker). The stripes variant merges those records in
  memory per bucket before emitting them.
- **Job 3 (deleted estimation).** Map-only. Each mapper loads the tiny parameter table
  (`r -> N0, N1, T01, T10`, four longs per distinct frequency — roughly 10^3–10^6 rows, not a list of n-grams)
  and computes `P_del`; map output is written directly, with no join shuffle.
- **Job 4 (order + normalization).** Range-partitions on `w1` so concatenated
  `part-r-*` files are globally ordered; groups `(w1, w2)`, normalizes to
  `P(w3 | w1 w2)` and sorts by probability descending. Pairs uses order inversion: a
  `+inf` marker **per prefix** (collapsed per map task by the combiner) plus one real
  record per trigram, so the reducer streams with **O(1) memory**; stripes keeps the
  `w3 -> probability` table for one prefix in memory.

Memory assumptions, as required by the brief:

- **No assumption** is made on mapper memory (no mapper buffers a group) or on reducer
  memory in **pairs** (Job 4 streams; Job 3 is map-only; Job 1/2 aggregate one key at a
  time).
- **Stripes** assumes only that the reducer can hold the `H_sum` table of **one prefix**
  (`w3 -> count/probability`) plus the small Job 2 bucket table.
- No job materializes a table mapping each frequency `r` to its **list of n-grams**;
  Job 2 holds only four counters per `r`.

The cost of order inversion is documented deliberately: before the combiner, Job 4 emits
**~2x** the map records — a `+inf` marker per trigram and the real record — and that is
the price of O(1) reducer memory in pairs mode. The per-map-task combiner collapses the
markers to at most one per prefix, so the shuffle itself carries roughly one marker per
prefix per map task instead of one per trigram; once Job 4 has many reducers this costs
minutes, not hours.

**Sample evidence.** `samples/mock-3gram.tsv` in text mode, both `impl.style` values:
`N0 = 41`, `N1 = 11`, `N = 52` (ratio 3.7:1), and both modes produce `final/` output that
agrees up to floating-point summation order (not necessarily bit-identical) with every
prefix summing to 1. The sample is small, so this is recorded evidence, not a balance
guarantee; the hash split has no hard failure threshold.

**Measured 1% calibration** (10 x 116 MiB block-aligned slices, `N = 3,449,447`, 9 x
`m4.large`, 16 reducers, snappy map output): the four-job step took **4 m 29 s** in both
`pairs` and `stripes` (combiner on); the two modes produced the same keys with a maximum
probability difference of `2.2e-16`; verification reported ascending prefixes and
`prefix_sum_violations = 0`. The pre-tuning build took 5 m 18 s on the same input and was
not globally ordered. A full-corpus projection from these counters (map throughput per
task, 16 concurrent containers) is roughly **2-2.5 h**; this is an estimate, not a
measurement of a full run.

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
| `--input=URI` | Explicit slice/text input instead of the full corpus (not with `--small`) |
| `--out-root=DIR` | Local artifact root (default `lab-run`) |
| `--seed=N`, `--sample-count=N`, `--min-rows=N` | Random-prefix sampling controls (default: random seed, 100, 5) |
| `--label=NAME` | Local run directory name under `--out-root` (default: generated) |
| `--dry-run` | Print the slice plan and `RunJobFlowRequest`; no AWS calls, no download |
| `--timeout-min=N` | Step wait limit (default 300, enough for the full run) |
| `--skip-joint-check` | Skip the `job3_probs` scan in the analyzer (recommended on the full corpus) |

`--small` is the load flag. It builds `N` block-aligned slices from spread offsets of the
122.3 GB corpus (5% ≈ 5,830 MiB, e.g. 10 × 583 MiB), uploads them under
`s3://<bucket>/lab-input/3gram-small-5pct-.../`, and passes that directory as the input.
Slices are used because a record-level sample would still scan the whole corpus.

A real run **rebuilds the jar and classpath first** (so the launcher and the cluster jar can
never diverge), submits with `EMRDriver`, waits for the `pipeline` step, then downloads
`job1_counts/`, `job2_params/`, `job3_probs/`, `final/`, and the step logs to
`<out-root>/<run>/`. A failed download, an empty `job1_counts/`/`job3_probs/`/`final/`, or
a download with fewer `final/part-*` files than S3 lists is fatal (the wrapper exits
non-zero instead of analyzing a partial result); it also waits for `syslog.gz`, which
carries the Hadoop counters. It also writes:

- `counters.txt` / `counters-all.tsv` — Hadoop counters for Jobs 1–4 (the 4-way
  `MAP_OUTPUT_RECORDS` / `MAP_OUTPUT_BYTES` / `REDUCE_INPUT_GROUPS` statistics)
- `verification.txt` — sort order, per-prefix sums, final-vs-joint check (the job3_probs
  scan; `scripts/analyze-run.py --skip-joint-check` skips that scan on full-scale runs,
  where the extra pass over `job3_probs/` is too expensive). Unless skipped, a missing or
  empty `job3_probs/`, a non-finite probability, or a final-vs-joint error above
  `1e-12` fails the analyzer (non-zero exit), like a sort or sum violation does.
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
pair required by the brief. Two unit caveats when reading the table: `Map output bytes`
is the **uncompressed** map-output size, while `Reduce shuffle bytes` is measured after
map-output compression (snappy on EMR), so the with/without-combiner comparison is about
records and bytes in the same column, not equal units across columns. `use.combiner`
only affects Jobs 1–2; Job 4 keeps its marker combiner in every configuration.

### Qualitative analysis report (10 bigrams)

Each run writes `sample/top5.tsv` (100 random prefixes with at least 5 distinct `w3`,
top-5 each) and `sample/sample-rows.tsv` (all rows of those prefixes with the joint
probability and `r0`, `r1`). Pick 10 interesting prefixes from `top5.tsv` and judge the
ranking. `sample/max-prefix.txt` has the sampled prefix with the most distinct next words.

## Output

### Pairs, full corpus

`s3://dsp-assignment-2-262171960391/runs/pairs-combiner-true-100pct-1797341975108/final/`

The folder is publicly readable (about 240 MB in 14 files, no AWS account needed). The files
are globally ordered: read them in order, from `part-r-00000` to `part-r-00013`.

- [part-r-00000](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00000)
- [part-r-00001](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00001)
- [part-r-00002](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00002)
- [part-r-00003](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00003)
- [part-r-00004](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00004)
- [part-r-00005](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00005)
- [part-r-00006](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00006)
- [part-r-00007](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00007)
- [part-r-00008](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00008)
- [part-r-00009](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00009)
- [part-r-00010](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00010)
- [part-r-00011](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00011)
- [part-r-00012](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00012)
- [part-r-00013](https://dsp-assignment-2-262171960391.s3.amazonaws.com/runs/pairs-combiner-true-100pct-1797341975108/final/part-r-00013)

Known limitation: with `r` defined as the sum of a trigram's counts in the two halves,
very large `r` values have `N0_r + N1_r = 0`, so the deleted estimate is undefined. On
the full corpus 6,498 trigrams (among them the most frequent ones, such as
`New York City`) are skipped for this reason. See `analysis-report.md`.
