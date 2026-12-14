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
the devcontainer (`.devcontainer/`) for the exact toolchain, or install JDK 8 and run
`bash scripts/setup-local.sh`.

```bash
mvn -q -DskipTests package                 # target/dsp-assignment-2-1.0-SNAPSHOT.jar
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
   `dsp-assignment-2-<12-digit-account-id>`. `EMRDriver` prints the name and does **not**
   create the bucket — create it once if it does not exist:

   ```bash
   aws s3 mb s3://dsp-assignment-2-<account-id>
   ```

3. Verify credentials without launching anything:

   ```bash
   aws sts get-caller-identity
   mvn -q -DskipTests package
   ```

Ground rules: never commit a key in any file; never log the secret; minimum IAM is EMR
full access + S3 on the derived bucket + EC2 describe/create + `iam:PassRole`; set a
billing alarm first — `m4.large` is not in the free tier.

## EMR

Remaining values to edit in `src/main/java/com/dsp/EMRDriver.java`:

- `withJar(...)` / `withMainClass(...)` / `withArgs(...)` — the step jar and its main
  class (currently `s3n://<bucket>/yourfile.jar`, `some.pack.MainClass`).
- `withEc2KeyName("yourkey")` — an existing EC2 key pair in the region.
- `REGION` (`us-east-1`), placement (`us-east-1a`), `m4.large`, 2 instances
  (1 master + 1 core), and the job-flow name (`jobname`).

The launcher pins `withHadoopVersion("2.6.0")`. If that release is rejected in your
account/region, switch to `withReleaseLabel("emr-6.15.0")` (Hadoop `3.3.6-amzn-1`,
Corretto 8) — same jar. Avoid `emr-7.x` (Corretto 17). Before any corpus-sized run, do a
one-file smoke step to prove the release launches, LZO is available and the classpath is
right.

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
| `job2.buckets` | `1` | **Stripes-only** Job 2 shuffle bucket count: the shuffle key is `bucket = key mod buckets`, where key is `r0`, `r1` or `r0+r1`. Independent of the reducer count (the default hash partitioner still applies); validated `>= 1`. Set it roughly to the reducer count for balanced reducers |
| `input.format` | `sequence` | `sequence` for the S3 LZO SequenceFiles, `text` for plain-text local samples |
| `params.path` | unset | Path to a precomputed Job 2 parameter table; when set, Job 2 is skipped and the table is read from this path |

Output layout under `<output>`:

| Directory | Content |
|---|---|
| `job1_counts/` | `w1 w2 w3 \t r0,r1` (pairs mode) or stripe lines `w1 w2 \t w3:r0:r1,...` (stripes mode) |
| `job2_params/` | Parameter rows: `r \t N0,N1,T01,T10` (one row per frequency `r`; skipped when `params.path` is set) |
| `job3_probs/` | Joint deleted-estimation probabilities: `w1 w2 w3 \t P_del(w1 w2 w3)` |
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
errors: `Pipeline` exits non-zero if either is > 0. `ZERO_PREFIX_SUM` in Job 4 counts
prefixes whose joint sum is ≤ 0; such prefixes are skipped. `ZERO_DENOMINATOR_TRIGRAMS`
in Job 3 counts trigrams skipped by the 0/0 rule — expected, not an error.

The Job 2 pairs-mode algorithm (three contributions per trigram, join semantics) is
described in `docs/job2-pairs-algorithm-short.md` (untracked local note, readable in the
repo checkout).

**Sample evidence.** `samples/mock-3gram.tsv` in text mode, both `impl.style` values:
`N0 = 41`, `N1 = 11`, `N = 52` (ratio 3.7:1), and both modes produce identical `final/`
output with every prefix summing to 1. The sample is small, so this is recorded evidence,
not a balance guarantee; the hash split has no hard failure threshold.

## Submission checklist

- [ ] sources (no jars)
- [ ] output knowledge base, or its S3 URI, in this README
- [ ] statistics report (pairs/stripes × combiner on/off)
- [ ] analysis report (10 bigrams, top-5 next words)
- [ ] README with names, IDs, usernames, run instructions, memory assumptions
