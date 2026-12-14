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

## Submission checklist

- [ ] sources (no jars)
- [ ] output knowledge base, or its S3 URI, in this README
- [ ] statistics report (pairs/stripes × combiner on/off)
- [ ] analysis report (10 bigrams, top-5 next words)
- [ ] README with names, IDs, usernames, run instructions, memory assumptions
