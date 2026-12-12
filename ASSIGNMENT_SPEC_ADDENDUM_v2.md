# Assignment 2 — Distributed Trigram Language Model (Deleted Estimation)
## Specification v2 — Grilled against the assignment and the Hadoop execution model

> **Status:** proposed replacement for `ASSIGNMENT_SPEC_ADDENDUM.md` (v1). v1 is **not** edited.
> **Date:** 2026-11-30
> **Scope:** the graded requirements in `assignment-2.md` + a correct Hadoop 2.x/3.x MapReduce design.
> **Rule of thumb:** where the assignment is ambiguous, v2 states the ambiguity, picks a defensible
> default, and marks it **[STAFF]**. Do not silently “resolve” an ambiguity by coding one branch.
>
> **Read this first:** Section 2 is the grill. Section 5 is the per-job Hadoop component map you asked
> for. Sections 3–4 are the decisions that make Section 5 coherent. Section 11 is what to ask Idan/Meni
> before the full-corpus run.

---

## 0. Verdict in one page

v1 is a good first draft of the *pipeline shape*, but it cannot be implemented as written without
making three silent decisions that change the numbers:

1. **It computes a joint probability, while the assignment’s own output example is conditional.**
   The three example prefixes each sum to 1.0, and the required “top-5 next words” analysis only makes
   sense conditionally. v1 never normalizes per prefix. **[F1]**
2. **Its Job 2/Job 3 are keyed incompatibly.** Job 2 emits statistics indexed by the *per-half* count
   (`r0` for Part 0, `r1` for Part 1), but Job 3 joins a trigram to a *single* `r`. A trigram with
   `r0 != r1` needs two statistics rows under the symmetric deleted-estimation formula. The assignment
   also writes “`C(w)=r`” (total count) while defining `N_r^0` as “occurring r times in the first part”;
   these cannot both be true. **[F2]**
3. **Its final sort cannot produce a globally ordered output.** Hashing `(w1,w2)` sends prefixes to
   arbitrary reducers, so `part-r-00000, part-r-00001, …` are individually sorted but not globally
   ordered. “Ordered by `w1w2` ascending” is a global requirement. **[F3]**

v2 fixes those and the smaller issues (counters, EMR release, `s3n://`, stop-word scope, split
granularity, class separation), and adds the missing **conditional-normalization stage**. The logical
pipeline grows from 4 to 5 stages; physical MapReduce job count is an implementation choice.

---

## 1. Ground truth: what `assignment-2.md` actually requires

Only these are graded requirements. Everything else is design.

| # | Requirement | Evidence in `assignment-2.md` |
|---|---|---|
| R1 | Build a MapReduce system that computes the probability of each **trigram** `(w1,w2,w3)` found in the corpus. | “Your Task” |
| R2 | Provide **two implementations**: `pairs` style and `stripes` style. | “You should provide two implementations…” |
| R3 | Input is the Google Books English 3-gram dataset, a **SequenceFile with block-level LZO compression**, at `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data`. 2-gram/1-gram are optional aids. | “The input corpus…”, “Reading the n-grams File” |
| R4 | Output is a list of trigrams and probabilities, ordered by **(1) `w1w2` ascending, (2) probability descending**. | “The output of the system…” |
| R5 | Use **deleted estimation** (two-way cross-validation) with the formula in the assignment. | “Probability Function” |
| R6 | `pairs`: **no assumption on memory capacity**. `stripes`: the reducer may store the `H_sum` table. **Neither** may assume a table mapping each `r` to its list of n-grams fits in memory. | “Scalability, Memory Assumptions” |
| R7 | Avoid redundant key-value pair generation. | “Your solution must avoid…” |
| R8 | Report mapper→reducer **record counts, sizes, and number of distinct keys**, for both styles, **with and without local aggregation** (combiner), from the Hadoop logs. | “Statistics” |
| R9 | Choose **10 interesting word pairs**, show their **top-5 next words**, and judge reasonableness. | “Analysis” |
| R10 | Remove stop words: “remove all bigram that contain stop words and not include them in your counts.” A list is provided. | “Stop Words” |
| R11 | Run on AWS EMR; Hadoop 2.6.0 preferred, another version allowed if problems. Local single-node testing is recommended before the big corpus. | “Technical Stuff”, “Additional Notes” |
| R12 | Submit sources (no jars), the output or an S3 link, the two reports, and a README with names/IDs/usernames/run instructions/memory justifications. | “Submission” |

**Not required by the assignment (v1 invented it):** a 20%-vs-100% corpus comparison. The assignment
says only “start by testing your system on a small file… then move to the big corpus.” A 20% run is a
useful *risk-reduction milestone*, not a deliverable. **[F7]**

**Also not required:** a specific number of MapReduce jobs, a specific job-flow step count, or a
specific intermediate format. Those are design choices.

---

## 2. Grill: what v1 gets wrong, and why

Severity: **B** = blocks correctness/credit; **H** = high risk of wrong numbers or wasted runs;
**M** = medium ambiguity that will cause rework; **L** = polish.

### F1 — **B** — Joint vs. conditional probability (v1 computes the wrong output shape)

**v1 says:** Job 3 emits `P_del(w1,w2,w3) = (T_r^01 + T_r^10) / (N (N_r^0 + N_r^1))`; Job 4 only sorts it.

**Problem:** The assignment’s formula is joint, but its concrete output example is conditional:

```
קפה נמס עלית    0.6
קפה נמס מגורען  0.4      -> 0.6 + 0.4 = 1.0
קפה שחור חזק    0.6
קפה שחור טעים   0.3
קפה שחור חם     0.1      -> 0.6 + 0.3 + 0.1 = 1.0
שולחן עבודה ירוק 0.7
שולחן עבודה מעץ  0.3      -> 0.7 + 0.3 = 1.0
```

Every prefix sums to 1.0. The “top-5 next words” analysis is a conditional-distribution analysis.
A raw joint `P_del` does not sum to 1 per prefix (and, as Appendix A shows, it does not even sum to 1
over the whole vocabulary; it leaves mass for unseen events). v1 never defines how the example’s
numbers could arise.

**v2 resolution:** Keep the joint `P_del` as the **intermediate** quantity, then add a
**per-prefix normalization stage**:

```
P(w3 | w1,w2) = P_del(w1,w2,w3) / Σ_{w3'} P_del(w1,w2,w3')
```

The sum runs over the **retained** trigrams of that prefix (after stop-word filtering). This is the
default output. Keep `-Dprob.mode=joint|conditional` so the joint values can still be audited.
**[STAFF]** Confirm that the grader wants conditional output (the example strongly implies it).

### F2 — **B** — Deleted-estimation `r` is inconsistent, and Job 2/Job 3 cannot join

**v1 says:**
- Job 2 mapper emits, for a trigram with `(r0,r1)`:
  - key `r0` → `PART0: N_{r0}^0 += 1, T_{r0}^{01} += r1`
  - key `r1` → `PART1: N_{r1}^1 += 1, T_{r1}^{10} += r0`
- Job 3 “joins by `r`” with a single `r` per trigram.

**Problem 1:** A trigram with `r0 != r1` needs **both** rows. The symmetric per-type generalization of
the formula is

```
P_del(t) = (T_{r0}^01 + T_{r1}^10) / ( N * (N_{r0}^0 + N_{r1}^1) )
```

which reads row `r0` for the `^0`/`^01` terms and row `r1` for the `^1`/`^10` terms. A single-`r`
lookup is only correct in the special case `r0 == r1` — which is the only case the assignment’s Hebrew
example actually demonstrates.

**Problem 2:** The assignment writes “where `C(w1…wn) = r`” (total corpus count), but defines
`N_r^0` as “the number of n-gram types occurring `r` times in the **first part**.” Those are different
indices. If you take `r = r0 + r1`, then `N_r^0` would mean “types occurring `r0+r1` times in Part 0” —
a different, usually much rarer class than the type’s own; it is empty whenever no type has that many
Part-0 occurrences, giving a zero denominator. Appendix A works this out on a six-type toy corpus. So
“`C = r`” cannot be read as the total count with the given `N_r` definitions.

**v2 resolution:** Define `deleted.r.mode` explicitly:
- `per-half` (**recommended, default**): the formula above, two rows per trigram.
- `part0` (single-`r` fallback): use `r = r0` for all four terms. Symmetric alternative is `part1`.
- `total` is **not implementable** with part-indexed `N_r`; reject it unless staff redefines the tables.

**[STAFF]** Confirm `per-half` vs. `part0`. This one question changes Job 2’s key, Job 3’s join, and
every probability in the report.

### F3 — **B** — The final output is not globally ordered

**v1 says:** `PrefixPartitioner` hashes `(w1,w2)` with `Objects.hash(w1,w2)`, so same-prefix trigrams
share a reducer.

**Problem:** Hash partitioning destroys global lexicographic order. Each reducer’s `part-r-*` is sorted,
but concatenating them in filename order is not sorted by `(w1,w2)`. The assignment requires a single
ordered list. Also, `Objects.hash(...) % numPartitions` can be negative; `getPartition` must return
`[0, numPartitions)`.

**v2 resolution:** Choose one:
- **Single reducer for the final sort** (recommended for the first correct run). Hadoop’s reduce-side
  sort spills to disk, so this does **not** violate “no memory assumption”; it costs throughput.
- **Total-order partitioning** (`TotalOrderPartitioner` + `InputSampler`) with multiple reducers, then
  `getmerge` in partition-file order (or a final merge step). Faster, more setup.
- A custom monotone range partitioner (e.g., by first-letter buckets) is acceptable only if you verify
  balanced ranges and document the bucket order.

**Never** hash-partition the final ordered output.

### F4 — **H** — “pairs vs. stripes” collapses after Job 1, and the contract table contradicts itself

**v1 says:** Section 2’s stripes Job 1 emits `Text("w1 w2")` + `StripeWritable`; Section 3’s contract
table says Job 1 output is `Text("w1 w2 w3")` + `Text("r0,r1")` **for both modes**. Jobs 2–4 are
identical for both.

**Problem:** If both styles normalize to pairs after Job 1, only Job 1 is a different implementation.
That is a thin reading of R2, and the 4-way statistics ablation then measures only Job 1 while v1
describes it as a pipeline-wide comparison. The assignment expects the pairs/stripes distinction to be
visible in the shuffle behavior.

**v2 resolution:** Define the style boundary explicitly and consistently:
- **Minimum defensible reading:** `pairs` and `stripes` are two implementations of the **counting
  stage** (Job 1). Downstream stages are shared. The 4-way report is scoped to Job 1 (and Job 2 if it
  preserves stripes). State this in the README.
- **Stronger, recommended reading:** carry the style through the **count and statistics** stages
  (Job 1 → Job 2), and optionally through the estimate stage (Job 3) when the `r → stats` table is
  small enough to broadcast. Converge at normalization/sort. Document where the styles converge.

Either way, the contract table must show **two** Job 1 outputs (pairs and stripes), not one.

### F5 — **H** — Job 4’s secondary-sort/grouping design loses data or is underspecified

**v1 says:** `Partitioner<TrigramProbKey, NullWritable>`, group by `(w1,w2)` in stripes mode, sort
entries. It does not set a sort comparator or grouping comparator.

**Problem:** If you group by prefix but the value is `NullWritable`, the reducer sees one key object
per group and a stream of `NullWritable`s; the other records’ `w3`/`probability` are not recoverable.
If you instead group by the full composite key, each trigram is its own reduce call and the “hold the
prefix in memory” plan is unnecessary — but then the prefix normalization needs a different pass.
Also, without explicit `setSortComparatorClass` / `setGroupingComparatorClass`, Hadoop uses the key’s
`compareTo` for both, which is not the intended secondary sort.

**v2 resolution:** Use the standard secondary-sort shape:
- **Key:** `(w1, w2, tag, probability)` — `tag=0` for the prefix-sum record, `tag=1` for trigram
  records. (Add `w3` as the final tie-breaker.)
- **Value:** carries the payload (`w3`, `probability`), never `NullWritable` when grouping by prefix.
- **Sort comparator:** `w1 ASC, w2 ASC, tag ASC, probability DESC, w3 ASC`.
- **Grouping comparator:** `(w1,w2)` only.
- **Partitioner:** `(w1,w2)` hash **for the normalization job only** (same prefix → same reducer); the
  final ordering job uses a total-order/single reducer, not this partitioner.
- **Reducer:** first value is the prefix sum; the rest are trigrams in descending-probability order;
  divide and emit. No buffering, so the pairs “no memory assumption” rule is respected.

### F6 — **H** — Statistics report uses the wrong counters for “records sent to reducers”

**v1 says:** Extract `MAP_OUTPUT_RECORDS`, `MAP_OUTPUT_BYTES` / `REDUCE_SHUFFLE_BYTES`, and “distinct
keys,” for the 4-way ablation.

**Problem:** `MAP_OUTPUT_RECORDS` counts mapper output **before** the combiner. With local aggregation,
the records actually sent to reducers are the combiner’s output (and the combiner may run 0, 1, or many
times during spills/merges). There is no built-in global “distinct map-output keys” counter. “Size” can
mean mapper-output bytes, combiner-output bytes, or shuffle bytes; they are different numbers.

**v2 resolution:** Report, per job and per run:
- `MAP_OUTPUT_RECORDS`, `MAP_OUTPUT_BYTES` — mapper output;
- `COMBINE_INPUT_RECORDS`, `COMBINE_OUTPUT_RECORDS`, `COMBINE_OUTPUT_BYTES` — local aggregation;
- `REDUCE_INPUT_RECORDS` — records actually fed to reducers (the primary “mappers→reducers” number);
- `REDUCE_INPUT_GROUPS` — distinct keys arriving at reducers (each key is one group);
- `REDUCE_SHUFFLE_BYTES` — network shuffle bytes.
Explain that the combiner can run zero or more times, so the “with aggregation” numbers are empirical,
not a deterministic fraction. See Section 8.

### F7 — **H** — “20% vs. 100% corpus” is invented, then treated as mandatory

v1 Section 1 and Phase 3 present a 20% run as a requirement. The assignment requires a small-file local
test, then the big corpus. Keep 20% as an optional cost/scale checkpoint, clearly labeled self-imposed.

### F8 — **M** — Input schema and SequenceFile key/value types are unspecified

**v1 says:** “Parse each input record and validate token structure (3 words, alphabetical characters,
valid integer counts).”

**Problem:** The Google 20090715 3-gram format is
`ngram \t year \t match_count \t page_count \t volume_count`. A trigram appears on **many lines**
(one per year); the count for the trigram is the sum of `match_count` across lines. “Alphabetical
characters” is an arbitrary filter: Google tokens include punctuation, numbers, and special tokens;
dropping them is not in R1/R10. The SequenceFile key/value `Writable` classes are not stated; using the
wrong mapper signature causes a runtime cast/IO error.

**v2 resolution:** Parse by `\t` into exactly 5 fields; split the `ngram` field on whitespace into
exactly 3 non-empty tokens; parse `match_count` as `long`; sum across years in the reducer. Do not
restrict to alphabetic by default; if a quality filter is desired, make it a documented
`-Dtoken.filter=none|alpha` flag and measure its effect. Before writing production code, run a
**preflight** that reads one SequenceFile record and prints `key.getClass()` and `value.getClass()`;
choose the mapper signature from that (see Section 5.1).

### F9 — **M** — Split granularity can destroy the held-out design

**v1 says:** “Assign each record/occurrence deterministically or pseudo-randomly to Part 0 or Part 1.”

**Problem:** A deterministic hash of the **trigram key** assigns *all* occurrences of a trigram to one
part. Then `r0 = 0` or `r1 = 0` for most trigrams, and the cross-counts `T` collapse. The split must be
at the **occurrence/instance** level (or at least at the input-line level, where lines are independent
year buckets), not at the trigram-type level.

**v2 resolution:** Default: a seeded Bernoulli per input line, keyed by `(ngram, year)` (and file/offset
if available), assigning the whole line’s `match_count` to one part. This is deterministic and
reproducible, and splits a trigram’s occurrences across years. Alternatives: per-occurrence Bernoulli
(expand counts; more faithful but more expensive) or a contiguous corpus half (matches the assignment’s
toy example but is less random). **[STAFF]** Confirm.

### F10 — **M** — Stop-word scope and case handling are unresolved

R10 literally says “remove all **bigram** that contain stop words,” but the task is trigrams. It also
does not say whether `N` counts filtered instances, or whether matching is case-sensitive.

**v2 resolution:** Default `-Dstopword.scope=any` (filter a trigram if any of its three words is a stop
word), matching case-insensitively with `Locale.ROOT` lowercasing while preserving the original token
in keys/output. Increment `N0`/`N1` only for **retained** instances; `N` is the retained-corpus size.
Provide `-Dstopword.scope=prefix` for the literal reading (filter only if `w1` or `w2` is a stop word).
**[STAFF]** Confirm scope; it changes which prefixes exist and therefore the conditional denominators.

### F11 — **M** — EMR release, S3 scheme, and LZO codec are not real on modern EMR

**v1 says:** Hadoop 2.6.0; `s3://` in the contract but `s3n://` in the driver; `SequenceFileInputFormat`
for LZO.

**Problem:**
- `withHadoopVersion("2.6.0")` is the legacy EMR API. Modern EMR releases are selected with
  `withReleaseLabel(...)`; Hadoop 2.6.0 is no longer offered in most regions.
- `s3n://` was removed in Hadoop 3. Use `s3://` (EMRFS) or `s3a://`. Pick one and use it everywhere.
- Reading block-compressed LZO SequenceFiles requires `com.hadoop.compression.lzo.LzoCodec` (jar +
  native library) on the classpath. Do not assume it is present. A one-record smoke step must prove it
  before a corpus-sized run.

**v2 resolution:** Pin **`emr-6.15.0`** (Hadoop 3.3.6, Corretto 8) or **`emr-5.36.0`** (Hadoop 2.10.x,
Corretto 8); both run a Hadoop-2.6-compiled jar for these APIs. Document the deviation from “2.6.0.”
Use `s3://`. Add an LZO preflight; if the codec is missing, add a bootstrap action for `hadoop-lzo` or
choose a release that bundles it. Avoid EMR 7.x (Corretto 17 + Hadoop 3.4 changes). **[STAFF]** Is
2.6.0 literally required, or is any Hadoop 2.x/3.x acceptable?

### F12 — **M** — Passing `N` between jobs is impossible across separate EMR steps

**v1 says:** “Single-command step-chaining runner … passing Hadoop Counters (`N`) from Job 1 to Job 3.”

**Problem:** A `Configuration`/counter is not shared across separate EMR steps (separate JVMs). If you
submit each job as its own step, Job 3 cannot read Job 1’s counters.

**v2 resolution:** Run the whole pipeline in **one driver JVM** (one EMR step whose main class is
`PipelineDriver`), calling `Job1.waitForCompletion(...)`, reading
`job1.getCounters().findCounter(...)`, and setting `N` in the next job’s `Configuration`. If you insist
on separate steps, persist `N0`,`N1` to a small S3/HDFS file and read it in the next step. Also see
F13: the launcher and the pipeline driver must be **different main classes**.

### F13 — **H** — The current `EMRDriver` is both launcher and pipeline, which would recurse

The existing `EMRDriver.main` calls `mapReduce.runJobFlow(...)`. If that same class is also set as the
EMR step’s `withMainClass`, the step running on the master will try to launch another cluster. v2
separates:
- `EmrLauncher` (run locally): builds `RunJobFlowRequest`, sets the step’s main class to
  `PipelineDriver`, prints the job-flow id.
- `PipelineDriver` (runs on the EMR master): runs Job 1 → … → final job sequentially.

The shaded jar contains both. The step’s `withJar` points at the uploaded jar; `withMainClass` is
`com.dsp.PipelineDriver`; the launcher is invoked locally as `com.dsp.EmrLauncher`.

### F14 — **M** — Counts can overflow `int`, and the denominator can overflow `long`

**v1 says:** `Text("0:<occurrences>")`, `IntWritable` in the starter code, and `N (N_r^0 + N_r^1)`.

**Problem:** Google `match_count` and `N` are large; `int` can overflow. `N * (N_r^0 + N_r^1)` can
exceed `2^63` even when `N` and `N_r` individually fit in `long`.

**v2 resolution:** Use `long` for `match_count`, `r0`, `r1`, `N`, `N_r`, `T_r`. Compute the
probability in `double`:

```java
double p = ((double) (T01 + T10)) / (((double) N) * ((double) (N0 + N1)));
```

Guard `N0 + N1 == 0` and `N == 0`.

### F15 — **L** — Output formatting, locale, and delimiter are unspecified

Choose and document: `w1 w2 w3 \t <probability>`, probability via `Double.toString(p)` (locale-free,
round-trippable) or `String.format(Locale.ROOT, "%.12f", p)`. The assignment’s example shows what looks
like one decimal; do not truncate that aggressively. Ties in probability are broken by `w3` ascending
for determinism.

### F16 — **L** — Combiner invariants and object reuse are not stated

Combiners may run 0..n times, on partial spills, and may reuse value objects. In stripes mode, merging
must copy/merge maps, not retain references to reused `StripeWritable` objects. The combiner must be
associative and commutative (sums are). “Avoid redundant key-value pairs” (R7) means: emit **one**
record per input line with its count/stripe, not one per occurrence; do not expand `match_count` into
individual pairs.

### F17 — **L** — v1’s stripes memory statement is inconsistent

v1 grants the reducer the `H_sum` table, then sometimes talks as if stripes also holds the prefix list
in the mapper. Define which stage may hold what. v2: `stripes` reducers may hold the **current prefix’s**
`w3 → probability` map; mappers must not accumulate an unbounded prefix→stripe map. See Section 6.4.

### F18 — **Info** — The assignment’s Hebrew worked example is not a reliable oracle

As transcribed, its `N_1^1` and `T_1^10` do not match its own Part 1 text, and its `N=12` list is
garbled. Do not unit-test against it. Build a clean toy corpus with hand-computed `r0/r1/N_r/T_r`
(Appendix A shows one).

---

## 3. Decisions v2 makes

These are the defaults. Each is a one-line change if staff says otherwise.

| ID | Decision | Rationale | Staff? |
|---|---|---|---|
| D1 | Output is **conditional** `P(w3\|w1,w2)`, normalized per prefix over retained trigrams; joint `P_del` kept as intermediate. `-Dprob.mode=conditional` default. | The example sums to 1 per prefix; the analysis is a next-word ranking. | **[STAFF]** |
| D2 | Deleted estimate uses **per-half** counts: `(T_{r0}^01 + T_{r1}^10) / (N (N_{r0}^0 + N_{r1}^1))`. Fallback `part0` is configurable. | Symmetric in the two halves; the only generalization consistent with the `N_r` definitions. | **[STAFF]** |
| D3 | Split at **input-line** granularity with a seeded Bernoulli on `(ngram, year)` (whole `match_count` to one part). Per-occurrence split is an option. | Deterministic, reproducible, splits a trigram’s year-buckets; avoids all-or-nothing type splits. | **[STAFF]** |
| D4 | Stop words: **any word** in the trigram, case-insensitive; `N` counts retained instances only. `prefix` scope configurable. | “Stop words are filtered” in NLP; keeps denominators consistent. | **[STAFF]** |
| D5 | `pairs` carries the style through Job 1 (and optionally Job 2); `stripes` does the same. Downstream normalization/sort is shared. | Makes the two implementations real without duplicating the sort logic. | No |
| D6 | Final output: **single reducer** for the first correct run; total-order partitioner + `getmerge` as the scale option. | Guarantees the required global order; streaming sort respects the memory rule. | No |
| D7 | EMR: `emr-6.15.0` (or `emr-5.36.0`), `s3://`, LZO preflight, one driver JVM, `EmrLauncher` separate from `PipelineDriver`. | Runs on a supported release; avoids `s3n`/codec/step-JVM traps. | **[STAFF]** on 2.6.0 |
| D8 | Counts/probabilities: `long` counters, `double` probability arithmetic, `Double.toString` output, `w3` tie-break. | Avoids overflow and locale/sort nondeterminism. | No |
| D9 | Token filter: none by default; optional `alpha` filter is documented and measured. | The assignment does not authorize dropping punctuation/numbers. | No |
| D10 | 20% corpus run is optional; the required path is local small file → full corpus. | Matches R11. | No |

---

## 4. Logical pipeline v2

The names are logical **stages**. A stage may be one MapReduce job or several (e.g., a two-pass
reduce-side join). The assignment does not fix the physical job count.

```
Input: Google 3-gram SequenceFile (prod) / TSV (local)
   │
   ▼
[Stage 1] INGEST · FILTER · SPLIT · COUNT                 (style-specific: pairs | stripes)
   │   out: per-trigram (r0,r1)        [pairs]
   │        per-prefix stripe {w3:(r0,r1)} [stripes]
   │   counters: N0, N1, retained instances
   ▼
[Stage 2] FREQUENCY-OF-FREQUENCIES + CROSS-COUNTS
   │   out: r -> (N_r^0, N_r^1, T_r^01, T_r^10)   [small aggregate table; no r->ngram lists]
   ▼
[Stage 3] DELETED ESTIMATE (join Stage 1 counts with Stage 2 stats)
   │   out: per-trigram joint P_del
   ▼
[Stage 4] CONDITIONAL NORMALIZATION PER PREFIX
   │   out: per-trigram P(w3|w1,w2) = P_del / Σ_w3' P_del
   ▼
[Stage 5] FINAL ORDER + TEXT OUTPUT
       out: w1 w2 w3 \t P, ordered by (w1,w2) ASC, P DESC, w3 ASC
```

Why the extra stage compared with v1: Stage 4 is exactly the missing step that makes the assignment’s
example values possible. It is also where pairs and stripes genuinely differ: stripes can sum the
current stripe in one reducer (the allowed `H_sum` memory), while pairs must stream a prefix-sum join
to avoid any per-prefix buffering.

---

## 5. Hadoop component map — the jobs and the components each one implements

Each row says **what class to write**, **what it extends/implements**, and **who owns it**.
“A” = Member A (data pipeline), “B” = Member B (estimate/sort/EMR), “S” = shared.

### 5.1 Stage 1 — Ingest, filter, split, count

| Component | Pairs implementation | Stripes implementation | Owner |
|---|---|---|---|
| **InputFormat** | `SequenceFileInputFormat<Text,Text>` (prod) or `TextInputFormat` (local), selected by `-Dinput.format=sequence\|text`. Verify actual key/value classes by preflight; if the SequenceFile key is `LongWritable`, use `SequenceFileInputFormat<LongWritable,Text>`. | same | A |
| **Input key/value** | `Text,Text` (preflight-confirmed) or `LongWritable,Text` | same | A |
| **Mapper** | `PairsIngestMapper extends Mapper<.., Text, TrigramWritable, PartCountWritable>`: parse 5 TSV fields; split `ngram` into 3 tokens; apply stop-word filter; assign part by seeded hash of `(ngram,year)`; emit `(trigram, (part, match_count))`. Do **not** expand `match_count`. | `StripesIngestMapper extends Mapper<.., Text, BigramWritable, CountStripeWritable>`: same parse/filter/split, but emit `((w1,w2), stripe{w3 -> (part, match_count)})`. One record per retained line. | A |
| **Combiner** | `PairsCountCombiner extends Reducer<TrigramWritable, PartCountWritable, TrigramWritable, PartCountWritable>`: sum `(part,count)` per trigram. Toggle with `-Duse.combiner=true\|false`. | `StripesCountCombiner extends Reducer<BigramWritable, CountStripeWritable, BigramWritable, CountStripeWritable>`: merge stripes (sum matching `w3` entries; copy, never retain reused objects). Same toggle. | A |
| **Partitioner** | `HashPartitioner<TrigramWritable, PartCountWritable>` (default) or a custom non-negative `(hash & Integer.MAX_VALUE) % numPartitions`. | `HashPartitioner<BigramWritable, CountStripeWritable>`. | A |
| **SortComparator** | default (`TrigramWritable.compareTo`: `w1,w2,w3`) | default (`BigramWritable.compareTo`: `w1,w2`) | A |
| **GroupingComparator** | default (full key) | default (full key) | A |
| **Reducer** | `PairsCountReducer`: sums all `(part,count)` for a trigram → `TrigramCountsWritable(r0,r1)`. Emits `(trigram, (r0,r1))`. | `StripesCountReducer`: merges stripes → `CountStripeWritable{w3 -> (r0,r1)}`. Emits `(prefix, stripe)`. | A |
| **OutputFormat** | `SequenceFileOutputFormat<TrigramWritable, TrigramCountsWritable>` (recommended) or `TextOutputFormat` for debugging. | `SequenceFileOutputFormat<BigramWritable, CountStripeWritable>`. | A |
| **Counters** | custom enums `N0`, `N1` (sum of retained `match_count` per part), `RETAINED_INSTANCES`, `FILTERED_INSTANCES`, `MALFORMED_LINES`. | same | A |
| **DistributedCache** | stop-words file via `job.addCacheFile(uri#stopwords)`; load in `setup()`, strip `\r`, lowercase for matching. | same | A |
| **Driver** | `Stage1Driver.runPairs(conf, input, output)`: set classes, input format, combiner toggle, reducers, counters. | `Stage1Driver.runStripes(...)`. | A |

**Non-negotiables**
- The mapper emits **one record per input line** (with its `match_count`), not one per occurrence.
- `r0`/`r1` are `long`.
- The combiner is set only when `use.combiner=true`; “without local aggregation” means
  `job.setCombinerClass(null)`.
- The mapper must not accumulate a global prefix→stripe map.

### 5.2 Stage 2 — Frequency-of-frequencies and cross-counts

This stage is where the “no `r → list of ngrams` table” rule is honored: emit **aggregate scalars** per
`r`, never a list of n-grams.

| Component | Implementation | Owner |
|---|---|---|
| **InputFormat** | `SequenceFileInputFormat` (or `TextInputFormat` in local mode), matching Stage 1 output. | A |
| **Mapper (pairs)** | `PairsStatsMapper extends Mapper<TrigramWritable, TrigramCountsWritable, IntWritable, FreqStatsPartialWritable>`: for `(r0,r1)` emit `(r0, PART0, N+=1, T+=r1)` and `(r1, PART1, N+=1, T+=r0)`. Include `r=0` rows. | A |
| **Mapper (stripes)** | `StripesStatsMapper extends Mapper<BigramWritable, CountStripeWritable, IntWritable, FreqStatsPartialWritable>`: iterate the stripe and emit the same two records per `w3`. | A |
| **Combiner** | `FreqStatsCombiner`: sum `N` and `T` per `(r, part)`. Toggle with `use.combiner`. | A |
| **Partitioner** | `HashPartitioner<IntWritable, FreqStatsPartialWritable>` on `r` (non-negative). | A |
| **Sort/Group** | default (`IntWritable` numeric ascending); group by `r`. | A |
| **Reducer** | `FreqStatsReducer`: for each `r` emit `(r, FreqStatsWritable(N_r^0, N_r^1, T_r^01, T_r^10))`. Values are `long`. | A |
| **OutputFormat** | `SequenceFileOutputFormat<IntWritable, FreqStatsWritable>` (recommended). | A |
| **Counters** | none required; optional `STATS_ROWS`. | A |
| **Driver** | `Stage2Driver.run(...)`. | A |

**Correctness notes**
- If `deleted.r.mode=per-half`, this table is used by **two** lookups (`r0` and `r1`); do not change the
  key to a single `r`.
- The reducer must not materialize `r → [trigrams]`. It only sums.
- `r=0` is a valid row and must be emitted: a trigram absent from one half contributes to `N_0^*` and
  `T_0^*`.

### 5.3 Stage 3 — Deleted estimate (join counts with stats)

Two implementations are acceptable. Choose based on the measured size of the Stage 2 table.

**3A. Reduce-side join (strict pairs; no memory assumption) — recommended default**

Because the per-half formula needs rows `r0` and `r1`, the join cannot be a single-key lookup in one
pass. Use two passes (or one job per pass):

- **Pass 3a (join by `r`):**
  - Inputs: Stage 1 counts + Stage 2 stats via `MultipleInputs`.
  - Stats mapper: key `(r, tag=0)`, value = the stats tuple.
  - Counts mapper: for each trigram with `(r0,r1)` emit **two** records:
    `(r0, tag=1, trigram, PART0, r1)` and `(r1, tag=1, trigram, PART1, r0)`.
  - Key: `(r, tag)`; sort by `r` ASC, `tag` ASC; group by `r`. The stats row arrives first.
  - Reducer emits a **partial** keyed by trigram: `(trigram, PART0, T_{r0}^01, N_{r0}^0)` and
    `(trigram, PART1, T_{r1}^10, N_{r1}^1)`. It cannot compute the final fraction yet because it sees
    only one `r`.
- **Pass 3b (combine partials by trigram):**
  - Key `TrigramWritable`; value = partial. Reducer pairs the PART0 and PART1 partials and computes
    `P_del = (T01 + T10) / (N * (N0 + N1))`. Guard `N0+N1==0`.
  - Output: `(trigram, DoubleWritable(P_del))`.

If staff confirms `deleted.r.mode=part0`, Pass 3b is unnecessary: join by `r0` only and compute the
fraction in the reducer.

**3B. Map-side join (optional optimization; only if the Stage 2 table is proven small)**

- Load `r → stats` into memory in the mapper via `DistributedCache`/`Job.addCacheFile`.
- For each trigram, look up `r0` and `r1` and emit `(trigram, P_del)`.
- This assumes the **stats table** fits, not that `r → ngram-list` fits. Still, pairs mode is supposed
  to make no memory assumption, so use 3B only for `stripes` or with a measured size bound and a clear
  README justification. The assignment forbids the `r → ngram-list` table, not the `r → stats` table,
  but do not hand-wave the distinction.

| Component | Reduce-side (pairs) | Map-side (optional stripes) | Owner |
|---|---|---|---|
| **InputFormat** | `SequenceFileInputFormat` for both inputs; `MultipleInputs.addInputPath(job, stage1, ..., CountsMapper.class)` and `... stage2, ..., StatsMapper.class`. | `SequenceFileInputFormat` for counts; stats in cache. | B |
| **Mapper** | `EstimateStatsMapper` (tag 0), `EstimateCountsMapper` (tag 1, two emits per trigram). | `EstimateMapSideMapper`: parse counts, lookup stats, emit `P_del`. | B |
| **Partitioner** | `HashPartitioner` on `r` (non-negative). | none (map-only) or hash on trigram. | B |
| **SortComparator** | `(r, tag)` ascending. | default. | B |
| **GroupingComparator** | `r` only. | default. | B |
| **Reducer** | `EstimateJoinReducer` (partials) + `CombinePartialsReducer` (final). | none. | B |
| **OutputFormat** | `SequenceFileOutputFormat<TrigramWritable, DoubleWritable>`. | same. | B |
| **Counters** | `JOIN_STATS_ROWS`, `JOIN_COUNT_RECORDS`, `ZERO_DENOMINATOR`. | same. | B |
| **Driver** | `Stage3Driver.runReduceSide(...)`. | `Stage3Driver.runMapSide(...)`. | B |

### 5.4 Stage 4 — Conditional normalization per prefix

**Pairs implementation (streaming; no per-prefix buffering)**

1. **4a — prefix sums:** map `(trigram, P_del)` → `(prefix, P_del)`; reduce sums per prefix →
   `(prefix, prefixMass)`.
2. **4b — divide:** reduce-side join of Stage 3 probabilities and 4a prefix masses.
   - Key: `PrefixSortKey(w1, w2, tag, probability, w3)`.
     `tag=0` for the prefix-mass record, `tag=1` for trigram records.
   - Sort: `w1 ASC, w2 ASC, tag ASC, probability DESC, w3 ASC`.
   - Group: `(w1,w2)`.
   - Partition: hash `(w1,w2)` (same prefix → same reducer).
   - Value: payload (`w3`, `probability`); **not** `NullWritable`.
   - Reducer: first value is `prefixMass`; subsequent values are trigrams in descending `P_del` order;
     emit `(trigram, P_del / prefixMass)`. Streaming, so pairs keeps its no-memory-assumption promise.
   - Guard `prefixMass == 0`.

**Stripes implementation (allowed `H_sum` memory)**

- Stage 3 emits `(prefix, stripe{w3 → P_del})`.
- Stage 4 reducer sums the stripe to `H_sum`, divides each entry, sorts `w3` by probability descending,
  emits `(prefix, stripe{w3 → P(w3|prefix)})`. This is exactly the permitted `H_sum` table.

| Component | Pairs | Stripes | Owner |
|---|---|---|---|
| **InputFormat** | `SequenceFileInputFormat` for Stage 3 + 4a. | `SequenceFileInputFormat` for Stage 3 stripes. | B |
| **Mapper** | `PrefixSumMapper` (4a), `NormalizeJoinMapper` (4b, tags stats/counts). | `NormalizeStripeMapper` (identity/parse). | B |
| **Partitioner** | `HashPartitioner<PrefixSortKey, ...>` on `(w1,w2)`, non-negative. | hash on `(w1,w2)`. | B |
| **SortComparator** | `PrefixSortKey.compareTo`: prefix ASC, tag ASC, prob DESC, w3 ASC. | stripe entries sorted in-reducer. | B |
| **GroupingComparator** | `PrefixGroupingComparator`: `(w1,w2)` only. | default. | B |
| **Reducer** | `PrefixSumReducer` (4a), `NormalizeJoinReducer` (4b). | `NormalizeStripeReducer` (sum, divide, sort). | B |
| **OutputFormat** | `SequenceFileOutputFormat<TrigramWritable, DoubleWritable>`. | `SequenceFileOutputFormat<BigramWritable, ProbStripeWritable>`. | B |
| **Counters** | `ZERO_PREFIX_MASS`, `NORMALIZED_TRIGRAMS`. | same. | B |
| **Driver** | `Stage4Driver.runPairs(...)`. | `Stage4Driver.runStripes(...)`. | B |

### 5.5 Stage 5 — Final global order and text output

| Component | Implementation | Owner |
|---|---|---|
| **InputFormat** | `SequenceFileInputFormat` (or text) for Stage 4. | B |
| **Mapper** | `FinalSortMapper`: emit `(TrigramProbKey(w1,w2,prob,w3), NullWritable)`. | B |
| **Key** | `TrigramProbKey implements WritableComparable`: `compareTo` = `w1` ASC, `w2` ASC, `prob` DESC (`Double.compare(other.prob, this.prob)`), `w3` ASC. | B |
| **Partitioner** | **Total-order** (`TotalOrderPartitioner` + `InputSampler`) **or** a single reducer. **Do not hash.** If you use a custom range partitioner, ranges must be monotone and balanced. | B |
| **SortComparator** | `TrigramProbKey.compareTo` (or an explicit `setSortComparatorClass`). | B |
| **GroupingComparator** | full key (default). Each trigram is one group; the reducer order is the key order. | B |
| **Reducer** | `FinalSortReducer` (identity): emit `w1 w2 w3 \t Double.toString(prob)`. | B |
| **OutputFormat** | `TextOutputFormat<Text, Text>` with tab separator; `Text` key `w1 w2 w3`, `Text` value probability. | B |
| **Num reducers** | `1` for guaranteed global order (recommended first run); `>1` only with total-order partitioning + a documented merge. | B |
| **Counters** | optional `OUTPUT_TRIGRAMS`. | B |
| **Driver** | `Stage5Driver.run(...)`; optionally fold Stage 5 into Stage 4 when Stage 4 already uses a total-order/single reducer and emits in order. | B |

**Global-order proof**
- Single reducer: one `part-r-00000`, ordered by the key comparator.
- Total-order: `part-r-00000 … part-r-0000N` are monotone in range; `hadoop fs -getmerge` concatenates
  in that order. Document the merge command in the README.
- The tie-break `w3` ASC makes the output deterministic.

---

## 6. Cross-job contracts

### 6.1 Paths (illustrative; derive the bucket at runtime)

| Stage | Output path | Key | Value |
|---|---|---|---|
| 1 pairs | `s3://<bucket>/tmp/stage1-pairs/` | `TrigramWritable` | `TrigramCountsWritable(r0,r1)` |
| 1 stripes | `s3://<bucket>/tmp/stage1-stripes/` | `BigramWritable` | `CountStripeWritable{w3 -> TrigramCountsWritable}` |
| 2 | `s3://<bucket>/tmp/stage2/` | `IntWritable r` | `FreqStatsWritable(N0,N1,T01,T10)` |
| 3 | `s3://<bucket>/tmp/stage3/` | `TrigramWritable` | `DoubleWritable P_del` |
| 3 (stripes, if preserved) | `s3://<bucket>/tmp/stage3-stripes/` | `BigramWritable` | `ProbStripeWritable{w3 -> DoubleWritable}` |
| 4a | `s3://<bucket>/tmp/stage4a/` | `BigramWritable` | `DoubleWritable prefixMass` |
| 4 pairs | `s3://<bucket>/tmp/stage4/` | `TrigramWritable` | `DoubleWritable P(w3\|w1,w2)` |
| 4 stripes | `s3://<bucket>/tmp/stage4-stripes/` | `BigramWritable` | `ProbStripeWritable{w3 -> DoubleWritable}` |
| 5 | `s3://<bucket>/output/final/` | `Text "w1 w2 w3"` | `Text "<probability>"` |

Use unique run prefixes (`.../run-<timestamp>/`) so old outputs never collide. Delete old prefixes.

### 6.2 Writable types (implement `Writable` / `WritableComparable`)

| Type | Fields | Notes |
|---|---|---|
| `TrigramWritable` | `Text w1, w2, w3` | `compareTo` lexicographic `(w1,w2,w3)`; `hashCode` consistent. |
| `BigramWritable` | `Text w1, w2` | prefix key. |
| `PartCountWritable` | `byte part; long count` | `part ∈ {0,1}`. |
| `TrigramCountsWritable` | `long r0, r1` | counts are `long`. |
| `CountStripeWritable` | `Map<Text, TrigramCountsWritable>` | Stage 1/2 stripes; custom `write/readFields`; **copy on read**; merge helper. |
| `ProbStripeWritable` | `Map<Text, DoubleWritable>` | Stage 3/4 stripes; sort entries in-reducer; copy on read. |
| `FreqStatsPartialWritable` | `byte part; long n; long t` | mapper/combiner partial. |
| `FreqStatsWritable` | `long N0,N1,T01,T10` | one row per `r`. |
| `PrefixSortKey` | `Text w1,w2; byte tag; double prob; Text w3` | secondary sort key. |
| `TrigramProbKey` | `Text w1,w2,w3; double prob` | final sort key. |
| `TrigramProbWritable` | `TrigramWritable t; double p` | payload for joins. |

Do not use `IntWritable` for corpus counts. Do not put mutable maps in reused value objects without
copying.

### 6.3 Counters

| Counter | Where | Meaning |
|---|---|---|
| `N0`, `N1` | Stage 1 mapper | sum of retained `match_count` assigned to Part 0/1 |
| `RETAINED_INSTANCES` | Stage 1 mapper | `N0 + N1` |
| `FILTERED_INSTANCES` | Stage 1 mapper | instances dropped by stop-word/parse rules |
| `MALFORMED_LINES` | Stage 1 mapper | lines skipped |
| `JOIN_STATS_ROWS` | Stage 3 | rows in the stats table |
| `ZERO_DENOMINATOR` | Stage 3 | guarded cases |
| `ZERO_PREFIX_MASS` | Stage 4 | guarded cases |
| `OUTPUT_TRIGRAMS` | Stage 5 | emitted lines |

Read `N = N0 + N1` from the Stage 1 `Job` object after `waitForCompletion` and set it in Stage 3’s
`Configuration` (same JVM). Do not increment counters in the combiner (they would be counted multiple
times across combiner runs).

### 6.4 Memory assumptions (must appear in the README)

- **pairs:** no corpus-proportional table in memory. Mappers hold only the stop-word set and the current
  record; reducers stream values. Stage 3 uses the reduce-side join (3A), not a broadcast table.
  Stage 4b streams the prefix group (sum first, then trigrams in sort order); it does not buffer the
  prefix’s trigram list. The final single reducer sorts externally via spills, so it is memory-safe.
- **stripes:** the reducer may hold the **current prefix’s** `H_sum` map (`w3 → count/prob`), as
  permitted. Mappers must not accumulate a global `prefix → stripe` map; emit per line or per spill.
  The combiner merges stripes for the same prefix only.
- **both:** never materialize `r → list of n-grams`. Stage 2 emits scalar aggregates per `r`.
- If you enable the map-side join (3B), state the measured bound on the `r → stats` table and why it is
  not an `r → ngram-list` table.

---

## 7. Division of labor (v2)

| Area | Member A | Member B | Shared |
|---|---|---|---|
| Writables & parser | `NgramParser`, `StopWordsFilter`, `PartSplitter` | review | `TrigramWritable`, `BigramWritable`, `CountStripeWritable`, `ProbStripeWritable`, `TrigramCountsWritable` |
| Stage 1 | `PairsIngestMapper`, `StripesIngestMapper`, combiners, reducers, `Stage1Driver` | review | input-format preflight, stop-words cache |
| Stage 2 | `PairsStatsMapper`, `StripesStatsMapper`, `FreqStatsCombiner`, `FreqStatsReducer`, `Stage2Driver` | review | `FreqStatsWritable` |
| Stage 3 | — | `EstimateJoinReducer`, `CombinePartialsReducer`, `Stage3Driver` | join key definition |
| Stage 4 | — | `PrefixSumMapper/Reducer`, `NormalizeJoinMapper/Reducer`, `NormalizeStripeReducer`, `Stage4Driver` | normalization formula |
| Stage 5 | — | `FinalSortMapper/Reducer`, `TrigramProbKey`, `Stage5Driver` | output format |
| EMR | — | `EmrLauncher`, `PipelineDriver`, S3/IAM, LZO preflight | run scripts |
| Reports | test corpus + expected values | 4-way statistics, 10-pair analysis, README | review |

**Integration contract:** A delivers Stage 1/2 output in the typed formats of Section 6; B consumes them.
Agree on the `deleted.r.mode` and `prob.mode` flags before either writes code.

---

## 8. Reports: exact counters and templates

### 8.1 The 4-way ablation

Run the **same** input (same subset, same seed, same stop-word scope) four times:

| Run | Style | Combiner |
|---|---|---|
| 1 | pairs | on |
| 2 | pairs | off |
| 3 | stripes | on |
| 4 | stripes | off |

Report the counters for the **style-specific stage** (Stage 1, and Stage 2 if it preserves the style).
If you want a pipeline-wide table, add a separate table; do not mix jobs.

| Metric | Counter | Run 1 | Run 2 | Run 3 | Run 4 |
|---|---|---|---|---|---|
| Mapper output records | `MAP_OUTPUT_RECORDS` | | | | |
| Mapper output bytes | `MAP_OUTPUT_BYTES` | | | | |
| Combiner input records | `COMBINE_INPUT_RECORDS` | | | | |
| Combiner output records | `COMBINE_OUTPUT_RECORDS` | | | | |
| Combiner output bytes | `COMBINE_OUTPUT_BYTES` | | | | |
| Records fed to reducers | `REDUCE_INPUT_RECORDS` | | | | |
| Distinct keys at reducers | `REDUCE_INPUT_GROUPS` | | | | |
| Shuffle bytes | `REDUCE_SHUFFLE_BYTES` | | | | |

**Wording for the README:** “The number of key-value records sent from mappers to reducers is best read
from `REDUCE_INPUT_RECORDS` after any local aggregation; `MAP_OUTPUT_RECORDS` is the mapper’s output
before the combiner, and `COMBINE_OUTPUT_RECORDS` is the combiner’s output. A combiner may run zero or
more times, so the aggregated numbers are empirical. The number of different keys arriving at reducers
is `REDUCE_INPUT_GROUPS`.”

Notes:
- Local-mode (`LocalJobRunner`) counters are useful for correctness tests but are not the EMR report.
  Take the report from the EMR job history/logs.
- If a job is retried, use the successful attempt’s counters; document any retries.
- If `REDUCE_INPUT_RECORDS` is unavailable in a map-only stage, say so and report `MAP_OUTPUT_RECORDS`.

### 8.2 Qualitative analysis (10 pairs × top-5)

Use **conditional** probabilities (D1). Template:

| # | `w1 w2` | rank | `w3` | `P(w3\|w1w2)` | judgment |
|---|---|---|---|---|---|
| 1 | | 1 | | | |
| … | | 5 | | | |

Choose pairs with different profiles: frequent/functional, topical, ambiguous, and at least one where
the model is clearly wrong. Say why. If a prefix has fewer than 5 retained trigrams, show all and note it.

### 8.3 Statistics caveat

The assignment’s “number of key-value records … and their size … and the number of different keys” can
be read at three points (mapper output, combiner output, reducer input). v2 reports all three and names
the primary number. That is defensible and more informative than a single ambiguous figure.

---

## 9. EMR / AWS execution reality

### 9.1 Launcher vs. pipeline (fixes F13)

- `com.dsp.EmrLauncher` (run locally): reads `~/.aws/credentials` via the default provider chain, derives
  the bucket from `sts:GetCallerIdentity`, builds `RunJobFlowRequest`, sets:
  - `withReleaseLabel("emr-6.15.0")` **or** `withReleaseLabel("emr-5.36.0")` (do not set both release
    label and `withHadoopVersion`);
  - `withJar("s3://<bucket>/jars/dsp-assignment-2.jar")`;
  - `withMainClass("com.dsp.PipelineDriver")`;
  - `withArgs(input, output, "-Dimpl.style=pairs", "-Duse.combiner=true", ...)`;
  - `withActionOnFailure("TERMINATE_JOB_FLOW")`, `withKeepJobFlowAliveWhenNoSteps(false)`;
  - `withLogUri("s3://<bucket>/logs/")`;
  - `m4.large` master + core, 2 instances for the smoke run; scale after measuring.
- `com.dsp.PipelineDriver` (runs on the EMR master): parses args, runs Stage 1 → Stage 5 sequentially
  in one JVM, reads counters, sets `N` in the next `Configuration`, writes a run manifest.

### 9.2 Paths and schemes

- Use `s3://` consistently (**not** `s3n://`). EMRFS handles `s3://`; `s3a://` also works if you prefer
  the Hadoop S3A connector. Do not mix schemes in one run.
- The public input is `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data`.
  It is read-only; never write there.
- Create the output bucket once (`aws s3 mb s3://dsp-assignment-2-<account-id>`); the launcher prints the
  name but does not create it.

### 9.3 LZO / SequenceFile preflight (do this before any corpus run)

1. Upload a tiny jar containing a `SequenceFileDump` tool (or use `hadoop fs -text` if the codec is
   present).
2. On the cluster, read **one** record from the public 3-gram path and print `key.getClass()` and
   `value.getClass()`.
3. If `com.hadoop.compression.lzo.LzoCodec` is missing, add a bootstrap action for `hadoop-lzo` (or
   choose a release that bundles it) and set
   `io.compression.codecs=…,com.hadoop.compression.lzo.LzoCodec`.
4. Confirm the mapper signature (Section 5.1) from the printed classes.
5. Only then run a one-file/few-file step. Only then scale.

### 9.4 Cost and cleanup

- Set a billing alarm before the first run. `m4.large` is not in the free tier.
- Test locally on 100–500 lines first; then a small S3 subset; then the full corpus.
- `withKeepJobFlowAliveWhenNoSteps(false)` and `withActionOnFailure("TERMINATE_JOB_FLOW")` are set.
- Delete old S3 intermediate prefixes after a successful run; terminate any cluster you did not let
  auto-terminate.
- Do not log credentials or session tokens.

### 9.5 SDK/release caveats

- AWS SDK for Java v1 is in maintenance/EOL; the assignment explicitly permits deprecated parts. Keep
  the v1 calls in the launcher only.
- A Hadoop-2.6-compiled jar runs on Hadoop 2.10/3.3 for the APIs used here (`Job`, `Mapper`, `Reducer`,
  `SequenceFileInputFormat`, `MultipleInputs`, `TotalOrderPartitioner`). Validate in the smoke run.
- Avoid EMR 7.x (Corretto 17 + Hadoop 3.4) unless you verify the API changes.

---

## 10. Test plan and acceptance criteria

### 10.1 Unit / local tests (JUnit 5 + `LocalJobRunner`)

- **Parser:** valid 5-field line; 3 tokens; `match_count` as `long`; malformed lines counted, not
  thrown; UTF-8 tokens; CRLF stop-words file.
- **Splitter:** deterministic for the same `(ngram,year)`; roughly balanced; a trigram with two year
  lines can land in both parts.
- **Stop words:** any-word and prefix scopes; case-insensitive match; original case preserved.
- **Stage 1:** pairs vs. stripes produce the **same** `(r0,r1)` for the same input; combiner on/off
  produce the same result with different counters.
- **Stage 2:** `N_r`, `T_r` match a hand-computed toy corpus, including `r=0`, `r0=0`, `r1=0`.
- **Stage 3:** both `per-half` and `part0` modes on the toy corpus; guard zero denominators; no overflow
  (use large synthetic counts).
- **Stage 4:** conditional probabilities sum to 1 per prefix within floating tolerance; joint mode
  preserves `P_del`; zero-prefix-mass guard.
- **Stage 5:** global order test: merge all part files and assert `(w1,w2)` ASC, `prob` DESC, `w3` ASC.
- **End-to-end:** 100–500 line text corpus through all stages; expected output file byte-for-byte
  (modulo probability formatting) or numerically within `1e-9`.

### 10.2 Acceptance checklist (maps to R1–R12)

- [ ] `pairs` and `stripes` both run end-to-end and agree on the toy corpus. (R2)
- [ ] Production path reads the LZO SequenceFile after the preflight. (R3)
- [ ] Output is globally ordered and conditional (or documented joint, if staff says so). (R1, R4)
- [ ] Deleted-estimation mode is documented and matches the chosen formula. (R5)
- [ ] README states memory assumptions; no `r → ngram-list` table; pairs uses streaming join. (R6)
- [ ] No count expansion/redundant pairs. (R7)
- [ ] 4-way statistics table with named counters. (R8)
- [ ] 10-pair top-5 analysis with judgments. (R9)
- [ ] Stop-word rule and `N` treatment documented. (R10)
- [ ] EMR launcher/pipeline split; `s3://`; release label; smoke run; cleanup. (R11)
- [ ] Submission zip: sources, output or S3 link, reports, README. (R12)

---

## 11. Open questions for staff (ask before the full run)

1. **Joint vs. conditional (F1).** The formula is joint; the example’s prefix rows sum to 1.0. Should the
   knowledge base contain `P_del(w1,w2,w3)` or `P(w3|w1,w2)`? If conditional, normalize over retained
   trigrams per prefix (v2 default).
2. **Deleted-estimation `r` (F2).** Is `r` the per-half count (`r0`/`r1`, so a trigram uses rows `r0`
   and `r1`), or a single count? If single, is it `r0`, `r1`, or `r0+r1`? Note that `r=r0+r1` is
   incompatible with the assignment’s own `N_r^0 =` “occurring r times in the first part” definition
   (Appendix A shows the empty-table/zero-division problem).
3. **Split granularity (F9).** Per input line/year bucket, per occurrence, or contiguous corpus halves?
   The toy example splits a contiguous token stream; a random split is better for held-out estimation.
4. **Stop-word scope (F10).** Filter if any of the three words is a stop word, or only if the `(w1,w2)`
   bigram contains one? Is matching case-sensitive? Does `N` include filtered instances? (v2 default:
   any-word, case-insensitive, `N` retained only.)
5. **`N` definition.** Is `N` the total number of trigram **instances** in the retained corpus (v2
   default), or something else (types, tokens, unfiltered corpus)? It scales every probability.
6. **Hadoop version (F11).** Is Hadoop 2.6.0 literally required, or is a supported EMR release
   (`emr-6.15.0` / Hadoop 3.3.6, or `emr-5.36.0` / Hadoop 2.10) acceptable? The legacy
   `withHadoopVersion("2.6.0")` path may not be available.
7. **20% run (F7).** Is a 20%-vs-100% comparison expected, or is “small file → full corpus” enough?
8. **Output delimiter/precision.** Is `w1 w2 w3 \t P` acceptable, and how many digits? The example’s
   one-decimal display is not enough for ranking.

---

## 12. Repository reality check (do not build on the stubs)

- `src/main/java/com/dsp/NgramParserPairs.java` is a scratch word-count stub. It does **not** parse
  trigrams, has `FileInputFormat.addInputPath(job, );` (does not compile), uses `IntWritable` counts,
  and assumes a `SequenceFileInputFormat` mapper signature without checking the file’s key/value types.
  Replace it; do not extend it.
- `src/main/java/com/dsp/StopWordsFilter.java` is empty. Implement it per Section 5.1.
- `src/main/java/com/dsp/EMRDriver.java` is the assignment’s launcher template. It conflates launcher
  and pipeline (F13), uses `s3n://`, and leaves `yourfile.jar`/`some.pack.MainClass`/`yourkey`. Split it
  into `EmrLauncher` + `PipelineDriver`; use `s3://`; use a release label.
- `pom.xml` is correctly set up for JDK 8, Hadoop 2.6.0 `provided`, AWS SDK v1, and shading. Keep it.
  The shaded jar excludes Hadoop (provided) and includes the AWS SDK (launcher only).
- `bin/` is a stale duplicate of the root assignment/spec files. Treat the root files as authoritative;
  delete or ignore `bin/` before submission.
- `eng-stopwords.txt` has 318 entries; strip `\r` and blank lines; match case-insensitively.
- `README.md` is accurate about the toolchain and credentials but its submission checklist predates v2;
  update it to point at this file and the 5-stage pipeline.

---

## Appendix A — Deleted estimation: interpretations and a clean toy example

### A.1 The three candidate readings of `r`

Let a type `t` have `r0` occurrences in Part 0 and `r1` in Part 1.

| Reading | Formula | Verdict |
|---|---|---|
| `per-half` | `(T_{r0}^01 + T_{r1}^10) / (N (N_{r0}^0 + N_{r1}^1))` | **Recommended.** Symmetric; uses both rows; reduces to the assignment’s formula when `r0=r1`. |
| `part0` | `(T_{r0}^01 + T_{r0}^10) / (N (N_{r0}^0 + N_{r0}^1))` | Valid single-`r` fallback; asymmetric (uses Part 0’s count). `part1` is the mirror. |
| `total` | `r = r0+r1`, then `N_r^0` = “types with `r` occurrences in Part 0” | **Incompatible** with the assignment’s `N_r` definitions: the row at `r = r0+r1` counts types with that many **Part-0** occurrences, not the type’s own class; it is empty (zero denominator) whenever `r` exceeds the maximum half-count. Reject unless staff redefines `N_r`. |

### A.2 Toy bigram corpus (same mechanics as trigrams)

```
Part 0: x y x z x y        -> bigrams: xy, yx, xz, zx, xy
Part 1: x y x z w x y      -> bigrams: xy, yx, xz, zw, wx, xy
N0 = 5, N1 = 6, N = 11
```

| Type | r0 | r1 |
|---|---:|---:|
| xy | 2 | 2 |
| yx | 1 | 1 |
| xz | 1 | 1 |
| zx | 1 | 0 |
| zw | 0 | 1 |
| wx | 0 | 1 |

Frequency tables:

| r | N_r^0 | N_r^1 | T_r^01 | T_r^10 |
|---:|---:|---:|---:|---:|
| 0 | 2 | 1 | 2 | 1 |
| 1 | 3 | 4 | 2 | 2 |
| 2 | 1 | 1 | 2 | 2 |

(Check `r=0`: types with `r0=0` are `zw,wx`; their Part 1 counts sum to 2. The type with `r1=0` is
`zx`; its Part 0 count is 1. `r=1`: `N_1^0 = yx,xz,zx = 3`; `N_1^1 = yx,xz,zw,wx = 4`; `T_1^01 = 1+1+0 = 2`;
`T_1^10 = 1+1+0+0 = 2`. `r=2`: `xy` only; `T_2^01 = 2`, `T_2^10 = 2`.)

`per-half` probabilities:

| Type | Computation | P_del |
|---|---|---:|
| xy | `(2+2)/(11*(1+1))` | 0.181818 |
| yx | `(2+2)/(11*(3+4))` | 0.051948 |
| xz | `(2+2)/(11*(3+4))` | 0.051948 |
| zx | `(2+1)/(11*(3+1))` | 0.068182 |
| zw | `(2+2)/(11*(2+4))` | 0.060606 |
| wx | `(2+2)/(11*(2+4))` | 0.060606 |

Sum ≈ **0.4751**, not 1. That is expected for a deleted/held-out estimate: part of the mass is reserved
for unseen events. The assignment’s example rows summing to 1 therefore cannot be raw joint `P_del`;
they must be normalized (conditional). This is the strongest evidence for F1.

`part0` (single-`r`) probabilities for comparison:

| Type | Computation | P_del |
|---|---|---:|
| xy | `(2+2)/(11*(1+1))` | 0.181818 |
| yx | `(2+2)/(11*(3+4))` | 0.051948 |
| xz | `(2+2)/(11*(3+4))` | 0.051948 |
| zx | `(2+2)/(11*(3+4))` | 0.051948 |
| zw | `(2+1)/(11*(2+1))` | 0.090909 |
| wx | `(2+1)/(11*(2+1))` | 0.090909 |

Sum ≈ **0.5195**. The two readings differ materially (`zx`, `zw`, `wx`). Hence the **[STAFF]** question.

### A.3 Conditional normalization

For a prefix `p`, `P(w3|p) = P_del(p,w3) / Σ_{w3'} P_del(p,w3')`. In the toy corpus, treating `w1` as
the prefix: prefix `x` has `xy` 0.1818 and `xz` 0.05195 → sum 0.23377 → `P(y|x)=0.7778`,
`P(z|x)=0.2222`. Prefix `z` has `zx` 0.06818 and `zw` 0.06061 → `P(x|z)=0.5294`, `P(w|z)=0.4706`.
The normalized values sum to 1 per prefix, matching the assignment’s example shape.

---

## Appendix B — v1 section-by-section verdict

| v1 section | Verdict | v2 action |
|---|---|---|
| §1 Objective & constraints | Mostly correct; “20% vs 100%” invented; joint-only | Remove 20% as requirement; add conditional; keep dual implementations and memory rules |
| §2 Job 1 | Shape is right; “alphabetical” filter arbitrary; split granularity unsafe; SequenceFile types unstated | Section 5.1; preflight; per-line split; no alpha filter by default |
| §2 Job 2 | Aggregate-per-`r` is good (avoids `r→ngram-list`); key `r0`/`r1` conflicts with Job 3 | Section 5.2; keep aggregates; define `per-half` lookup |
| §2 Job 3 | Single-`r` join is wrong for `r0 != r1`; no two-pass join | Section 5.3; reduce-side two-pass; map-side optional |
| §2 Job 4 | Hash partitioner breaks global order; NullWritable/grouping loses data; no comparators | Section 5.4–5.5; secondary sort with payload; single/total-order final |
| §3 Contracts | Table contradicts §2 stripes; one output for both modes | Section 6; two outputs; typed writables |
| §4 Division of labor | Reasonable; “pass counters” across steps unaddressed | Section 7; one JVM; split launcher/pipeline |
| §5 Reports | 4-way ablation good; wrong/ambiguous counters | Section 8; exact counters and wording |
| §6 Open points | Good list, but v1 then hard-codes one branch | Section 11; keep open, make configurable |
| §7 Setup/schedule | Fine as internal plan; 20% phase not a requirement | Keep schedule as optional; remove mandatory 20% |

---

*End of v2. If a decision here is wrong, change the corresponding `-D` flag and the README, not the
whole spec.*
