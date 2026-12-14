# Assignment 2: Distributed Trigram Language Model (Deleted Estimation)
## Complete System Architecture, Specification & Division of Labor

> **Purpose:** This is the unified, self-contained engineering specification for Assignment 2 (*Knowledge-base for Word Prediction*). It merges the original architecture plan and division of labor with all mandatory requirements from the official assignment PDF.

---

## 1. System Objective & Core Constraints

Build a scalable distributed pipeline on **AWS EMR (Hadoop 2.6.0 MapReduce)** to estimate trigram probabilities over the **Google Books English 3-Gram dataset** using **Jelinek-Mercer Deleted Estimation** (two-way cross-validation), followed by secondary sorting, statistical ablation, qualitative analysis, and empirical scaling analysis (20% vs. 100% corpus).

### Mandatory Dual Implementations (`pairs` vs. `stripes`)
You must provide **two separate implementations** controllable via configuration (e.g., `-Dimpl.style=pairs|stripes`):
1. **`pairs` style:**
   * Keys represent individual trigrams `(w1, w2, w3)` (or composite sort keys).
   * **Memory Assumption:** **No assumption on memory capacity can be made** in Mappers or Reducers.
2. **`stripes` style:**
   * Keys represent the bigram prefix `(w1, w2)`; values are associative maps (`MapWritable` / custom `StripeWritable`) mapping each `w3` to its counts/probabilities.
   * **Memory Assumption:** You **may assume** that the `reduce` method can store the $H_{sum}$ table (the aggregated stripe map for a given `(w1, w2)`) in memory.
* **Global Constraint (Both Implementations):**
  * In **neither** `pairs` nor `stripes` may you assume that a table mapping each frequency $r$ to its list of n-grams can fit in memory.
  * **All memory assumptions must be explicitly justified** in the final `README`.

---

## 2. End-to-End MapReduce Pipeline Architecture

### **Input Format & Preprocessing**
* **Production S3 Corpus:**
  * 3-gram dataset: `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data`
  * *(Optional)* 2-gram / 1-gram datasets: `.../2gram/data`, `.../1gram/data`.
* **File Format:** The S3 n-grams files are **SequenceFiles with block-level LZO compression**, not plain-text TSV.
  * `Job 1` must use `SequenceFileInputFormat.class` in production.
  * Support a configurable flag (e.g., `-Dinput.format=text|sequence`) so local tests can run on plain-text sample files.
* **Stop Words:** Filter records using the provided English stop-words list distributed via Hadoop `DistributedCache` (or S3 URI). **Decided:** drop a trigram if **any** of `w1`, `w2`, `w3` is a stop word (any position); match case-insensitively (`Locale.ROOT`), preserving original case in keys. There is no `stopword.scope` option; the “prefix-only” reading is rejected. `N0`/`N1` count **retained** instances only.

---

### **Job 1: Corpus Ingestion, Filtering & Two-Way Partitioning (`Part 0` / `Part 1`)**
* **Input:** Google Ngrams (`ngram \t year \t occurrences \t pages \t books`) + Stop Words file.
* **Map Phase:**
  * Parse each input record and validate token structure (3 words, alphabetical characters, valid integer counts).
  * Filter out trigrams containing a stop word in any position (see *Stop Words* above).
  * Assign each whole input line to **Part 0** or **Part 1** by the lecturer’s deterministic split: `part = (ngram + "\t" + year).hashCode() & 1` (per `(ngram, year)` line, all `occurrences` to that part).
  * Emit:
    * **`pairs` mode:** Key: `Text("w1 w2 w3")`, Value: `Text("0:<occurrences>")` or `Text("1:<occurrences>")`.
    * **`stripes` mode:** Key: `Text("w1 w2")`, Value: `StripeWritable` mapping `w3 -> (0:<occ> | 1:<occ>)` (or equivalent).
  * Track total corpus tokens `N0`, `N1` (`N = N0 + N1`) via Hadoop Custom Counters (`Counters.TOTAL_N0`, `Counters.TOTAL_N1`).
* **Combiner Phase (Toggleable via `-Duse.combiner=true|false`):**
  * Locally aggregate `r0` (sum of Part 0 occurrences) and `r1` (sum of Part 1 occurrences) per trigram/stripe on each mapper node to minimize network shuffle overhead.
* **Reduce Phase:**
  * Sum all `r0` and `r1` values for each unique trigram `(w1, w2, w3)` (with `r0 >= 0`, `r1 >= 0`, `r0 + r1 > 0`; zero-count lines are dropped by the mapper, so Job 1 emits no `r = 0` trigram).
  * Emit:
    * Key: `Text("w1 w2 w3")` (or `Text("w1 w2")` with stripe in `stripes` mode, normalized before Job 2/3)
    * Value: `Text("r0,r1")`

---

### **Job 2: Frequency-of-Frequencies (`N_r`) & Cross-Count (`T_r`) Aggregation**
* **Input:** Output of Job 1 (`"w1 w2 w3" \t "r0,r1"`).
* **Map Phase:**
  * The lecturer’s rule governs: `P_del` uses a **single total frequency** `r = r0 + r1` and one parameter row `r`. `N_r^0`/`N_r^1` are the **exact per-half counts** (types with `r0 == r`, resp. `r1 == r`); `T_r^{01}` = sum of `r1` over types with `r0 == r`; `T_r^{10}` = sum of `r0` over types with `r1 == r`.
  * For every trigram with counts `(r0, r1)`, emit up to **three** contributions (`Job2Parser.contributions`; key 0 is never looked up and is skipped):
    * Key `r0` → `(N^0=1, N^1=0, T^{01}=r1, T^{10}=0)` (only when `r0 > 0`)
    * Key `r1` → `(0, 1, 0, T^{10}=r0)` (only when `r1 > 0`)
    * Key `r0 + r1` → `(0, 0, 0, 0)` marker, **only when `r0 > 0 && r1 > 0`**, so row `r` exists for every trigram that Job 3 will look up. A one-sided trigram (`r0 == 0` or `r1 == 0`) already has that row: its `r0 + r1` equals `r0` or `r1`, the key of one of its half contributions.
  * Stripes mode makes the same conditional adds into per-bucket `StatsStripeWritable`s (bucket = key mod `job2.buckets`, default 1).
* **Combiner Phase (Toggleable via `-Duse.combiner=true|false`):**
  * Sum the four statistics element-wise per key `r` locally before shuffle.
* **Reduce Phase:**
  * For each key `r`, sum all contributions to obtain the exact global row:
    * `N_r^0`: number of types occurring exactly `r` times in Part 0.
    * `N_r^1`: number of types occurring exactly `r` times in Part 1.
    * `T_r^{01}`: total Part-1 occurrences of the `N_r^0` types.
    * `T_r^{10}`: total Part-0 occurrences of the `N_r^1` types.
  * **Invariant:** a row `r = r0 + r1` exists for every trigram — from the marker for two-sided trigrams, from the half row for one-sided ones. Its `N_r^0 + N_r^1` can legitimately be `0` (e.g. a type with `(2,2)` has `r = 4` but nobody has a half count of 4).
  * Emit: Key: `LongWritable(r)`, Value: `Text("N_r^0,N_r^1,T_r^{01},T_r^{10}")`.

---

### **Job 3: Deleted Estimation Probability Calculation (Map-Side Join, Map-Only)**
* **Input:**
  1. Trigram counts from Job 1 (pairs rows `"w1 w2 w3" \t "r0,r1"`, or stripes rows `"w1 w2" \t "w3:r0:r1,..."` — the mapper is chosen by `impl.style`).
  2. Frequency parameter table from Job 2 (`r \t "N_r^0,N_r^1,T_r^{01},T_r^{10}"`), plus total corpus size `N` passed via Hadoop `Configuration`.
* **Execution Strategy (Map-Side Join):**
  * The parameter table is tiny — one row per distinct frequency `r`, four `long`s per row — so **each mapper loads it in `setup()`** into an in-memory `r -> (N_r^0, N_r^1, T_r^{01}, T_r^{10})` map and closes over it while streaming the Job 1 counts. There is **no reduce-side join, no secondary sort on `(r, tag)` and no reduce partitioner**; `Job3_DeletedEstimation.createJob` sets `setNumReduceTasks(0)`, so map output is written directly as `part-m-*`.
  * Memory assumption: one parameter row per distinct frequency `r` (roughly 10^3–10^6 rows, four longs each, well under the 1 GB map heap). Nothing maps `r` to its **list of n-grams**, which is what makes the join scalable.
  * **One lookup per trigram.** For `w` with `(r0, r1)` let `r = r0 + r1`:
    $$P_{del}(w_1, w_2, w_3) = \frac{T_{r}^{01} + T_{r}^{10}}{N \cdot (N_{r}^0 + N_{r}^1)}$$
  * **0/0 is skipped:** if `N_r^0 + N_r^1 == 0` the trigram gets no probability and increments counter `ZERO_DENOMINATOR_TRIGRAMS` (the first such row in a mapper task increments the diagnostic `ZERO_DENOMINATOR_PARAMS`, once per task — not once per row). This is expected, not an error.
  * **Real errors:** an absent row `r` increments `MISSING_PARAMS`; `Pipeline` fails (returns 1) if it is > 0. Global `N == 0` (empty retained corpus) is a separate hard error.
  * Emit: Key: `Text("w1 w2 w3")`, Value: `DoubleWritable(probability)`.
  * Failure counters (`BAD_PARAMS_LINE`, `BAD_TRIGRAM_LINE`, `MISSING_PARAMS`, `DUPLICATE_PARAMS`) increment at most once per map task and make `Pipeline` fail; `ZERO_DENOMINATOR_PARAMS` increments once per map task (a diagnostic signal) and `ZERO_DENOMINATOR_TRIGRAMS` counts the expected 0/0 skips per trigram.

---

### **Job 4: Secondary Sort & Final S3 Output Generation**
* **Input:** Output of Job 3 (`"w1 w2 w3" \t probability`).
* **Required Output Order:**
  1. `w1 w2` **ascending** (lexicographical)
  2. `P(w1, w2, w3)` **descending**
* **`pairs` Mode (Value-to-Key Secondary Sort):**
  * **Composite Key (`TrigramProbKey implements WritableComparable<TrigramProbKey>`):**
    * Fields: `String w1`, `String w2`, `String w3`, `double probability`.
    * `compareTo()`: (1) `w1` ASC, (2) `w2` ASC, (3) `probability` DESC (`Double.compare(other.probability, this.probability)`), (4) `w3` ASC (tie-breaker). The `w1`/`w2`/`w3` comparisons use Unicode **code-point** order (UTF-8 / Hadoop `Text` order, same as Python), not UTF-16 `String.compareTo`; the two differ only for supplementary characters, where `String.compareTo` would put a surrogate pair below U+E000..U+FFFF. `PrefixGroupingComparator` uses the same comparison for `w1`/`w2`, so grouping and sorting agree.
  * **Order inversion (one marker per prefix, not per trigram).** For each input trigram the mapper emits a `+inf` marker keyed by the prefix `(w1, w2)` whose value is the trigram's joint probability, plus the real record `(w1, w2, w3, prob)`. The marker sorts first within the prefix, so the Reducer learns the prefix total before the first trigram and can stream — **O(1) reducer memory**. A combiner sums the `+inf` markers of one map task into one marker per prefix (summation is associative), so the shuffle carries at most one marker per prefix per map task instead of one per trigram.
  * **Partitioner (`PrefixPartitioner extends Partitioner<TrigramProbKey, Text>`):** a **total-order range partition on `w1`**, not a hash of `(w1, w2)` (the value type is `Text`, the probability payload). `RangePartitioning` places boundaries at quantiles of a smoothed English word-initial frequency model over an alphabet that follows `String.compareTo` order: uppercase `A..Z`, then lowercase `a..z`, then every remaining character at or above U+0080. Counting boundaries `<= w1` is therefore monotone in `w1`: keys with the same `w1` share a partition, partition numbers ascend with `w1`, and concatenating `part-r-*` in index order yields global `w1 w2` order. Several boundaries may coincide (empty partitions are allowed).
* **`stripes` Mode:**
  * Group by `(w1, w2)` in the Reducer (holding $H_{sum}$ / `w3 -> probability` map in memory), sort entries by `probability` descending, and emit in order; `StripesRangePartitioner` applies the same `w1` range partition to the `Text` prefix key.
* **Final Output Line Format:** `w1 w2 w3 \t <probability>`, with the probability written as a **plain decimal** (`BigDecimal.stripTrailingZeros().toPlainString()`), never in exponent notation; zero (including `-0.0`) is written as `0`.

---

## 3. Technical Interfaces (Contract Between Member A & Member B)

| Stage | Path on S3 / HDFS | Key Format (`Text` / `Writable`) | Value Format (`Text` / `Writable`) | Metadata / Counters |
| :--- | :--- | :--- | :--- | :--- |
| **Job 1 Output** | `s3://<bucket>/tmp/job1_counts/` | `Text`: `"w1 w2 w3"` | `Text`: `"r0,r1"` | `Counters.TOTAL_N0`, `Counters.TOTAL_N1` |
| **Job 2 Output** | `s3://<bucket>/tmp/job2_params/` | `LongWritable`: `r` (a half count `r0`/`r1`, or a total `r0+r1`) | `Text`: `"N_r^0,N_r^1,T_r^{01},T_r^{10}"` | one row per `r`; Job 3 reads row `r0+r1` |
| **Job 3 Output** | `s3://<bucket>/tmp/job3_probs/` | `Text`: `"w1 w2 w3"` | `DoubleWritable`: `P_del` | Reads `N = TOTAL_N0 + TOTAL_N1` from `Configuration` |
| **Job 4 Output** | `s3://<bucket>/output/final/` | `Text`: `"w1 w2 w3"` | `Text`: `"<probability>"` | Sorted by `(w1, w2)` ASC, `prob` DESC |

---

## 4. Division of Labor

### **Member A: Data Pipeline, Partitioning & Statistical Counts (`Jobs 1 & 2`)**
* **Core Modules:**
  * `NgramParser` & `StopWordsFilter`: Parsing Google Ngrams (`SequenceFileInputFormat` + local text mode), normalization, and `DistributedCache` integration.
  * `PartSplitter`: Balanced 50/50 split between Part 0 and Part 1.
  * `Job1_TrigramCount`: Mapper, toggleable Combiner (`-Duse.combiner`), Reducer, `pairs`/`stripes` support, and Global Counters (`N0`, `N1`, `N`).
  * `Job2_FreqOfFreq`: Mapper, toggleable Combiner, and Reducer for `N_r^0, N_r^1, T_r^{01}, T_r^{10}`.
* **Verification & Testing:**
  * Build a synthetic test corpus (100–500 lines) with hand-calculated expected values for `r0`, `r1`, `N_r`, and `T_r` (including `r0 = 0`, `r1 = 0`, and split types with `r0 > 0`, `r1 > 0`).
  * Validate memory footprint and Combiner efficiency locally.

### **Member B: Estimation Join, Secondary Sort, EMR Orchestration & Reports (`Jobs 3 & 4` + AWS)**
* **Core Modules:**
  * `Job3_DeletedEstimation`: map-side join (parameters loaded in mapper `setup()`, map-only job) combining trigram frequencies with `(N_r, T_r)` parameters to compute `P_del`.
  * `Job4_SecondarySort`: `TrigramProbKey`, `PrefixPartitioner` (total-order range partition on `w1`, `pairs` mode), order-inversion marker + combiner (`pairs`), in-reducer stripe sorting (`stripes` mode), and plain-decimal output formatting.
  * `EMRDriver` (Main Orchestrator): Single-command step-chaining runner configuring S3 intermediate paths, passing Hadoop Counters (`N`) from Job 1 to Job 3, and handling cleanup/error logging.
* **Cloud Execution & Analysis:**
  * Configure AWS EMR cluster (`Hadoop 2.6.0`, `M4Large`, Master + Core EC2 instances, S3 buckets, IAM/credentials, JAR packaging).
  * Execute benchmark runs on **20% corpus** and **100% corpus**.
  * Run the **4-way statistics ablation** and compile the **10-pair qualitative analysis** + `README.md`.

---

## 5. Required Reports & Submission Checklist

### **A. Statistics Report (4-Way Comparison)**
Extract from Hadoop job logs/counters (`MAP_OUTPUT_RECORDS`, `MAP_OUTPUT_BYTES` / `REDUCE_SHUFFLE_BYTES`, distinct keys sent to Reducers) for **all 4 runs**:
1. `pairs` **WITH** local aggregation (`-Dimpl.style=pairs -Duse.combiner=true`)
2. `pairs` **WITHOUT** local aggregation (`-Dimpl.style=pairs -Duse.combiner=false`)
3. `stripes` **WITH** local aggregation (`-Dimpl.style=stripes -Duse.combiner=true`)
4. `stripes` **WITHOUT** local aggregation (`-Dimpl.style=stripes -Duse.combiner=false`)

### **B. Qualitative Analysis Report**
* Choose **10 "interesting" word pairs** `(w1, w2)`.
* Show their **top-5 predicted next words** `w3` and their probabilities.
* Judge whether the system reached reasonable decisions for each case.

### **C. AWS EMR & Cost-Safety Settings**
* Hadoop version: **`2.6.0`** (or another version if issues arise).
* Use **`M4Large`** instances and minimum instance count (e.g., 2) for debugging; always test locally on a small file first (`M4Large` is **not** in the AWS Free Tier).
* Set `.withKeepJobFlowAliveWhenNoSteps(false)` and `.withActionOnFailure("TERMINATE_JOB_FLOW")`.
* **Cleanup:** Release/delete all EC2/EMR/S3 resources after completion.

### **D. Final Zip Contents**
1. **All source code** (do **not** include `.jar` files).
2. **Output knowledge-base**, OR a **link to the S3 output directory** in `README`.
3. **Reports:** Statistics (4-way) + Analysis (10 word pairs, top-5 each).
4. **`README`:** Usernames, full names, IDs, build/run instructions, MapReduce step notes, and memory-assumption justifications.

---

## 6. Open Specification Points (Pending Staff Confirmation)

### Resolved (recorded decisions)
1. **50/50 Split Granularity — resolved:** per input line, `part = (ngram + "\t" + year).hashCode() & 1`; the whole line’s `occurrences` goes to that part.
2. **Definition of `r` in `P_del` — resolved (lecturer):** single total `r = r0 + r1`; `N_r^0/N_r^1` exact per-half counts. Job 2 emits the half contributions at `r0`/`r1` and, only for two-sided trigrams, the `(0,0,0,0)` marker at `r0+r1`; Job 3 does one map-side lookup at `r`.
3. **Stop Words Rule — resolved:** filter if **any** of `w1`, `w2`, `w3` is a stop word (case-insensitive); no prefix-only option.
4. **Zero denominator — resolved (lecturer):** `N_r^0 + N_r^1 = 0` does happen for ordinary high-`r` trigrams. Such trigrams are **skipped** and counted in `ZERO_DENOMINATOR_TRIGRAMS`. An absent row is `MISSING_PARAMS` (error, pipeline fails); global `N == 0` is a separate hard error.
5. **Output Probability Type — resolved:** the deliverable is the **conditional** `P(w3 | w1 w2)`, normalized per prefix in Job 4. Job 3 keeps emitting the joint `P_del(w1 w2 w3)` into `job3_probs`; Job 4 groups by prefix `(w1, w2)`, divides each trigram's probability by the prefix sum, and writes the result to `final/`. Invariant: for every prefix, the emitted probabilities of all `w3` sum to 1 — over the trigrams emitted for that prefix (trigrams skipped by the 0/0 rule are excluded). The joint estimates remain inspectable in `job3_probs`. (The original spec, `assignment-2.md` line 72, names the output `P(w1w2w3)`; the conditional reading is the chosen interpretation.)

### Still open
None — all previously open spec points are recorded as resolved decisions above.

---

## 7. Local Development Setup & Schedule

* **Recommended Local Environment:** Use **WSL2 (Ubuntu)** or **Docker** (Linux container with Java + Maven + Hadoop 2.6.0) rather than native Windows, to avoid `winutils.exe` issues and match AWS EMR.
* **Milestones:**
  * **Phase 1 (Days 1–2) — Setup & Local Prototyping:** Maven project (`pom.xml` with Hadoop 2.6.0 & AWS SDK), `Job 1 & 2` (Member A), `Job 3 & 4` (Member B).
  * **Phase 2 (Days 3–4) — Local Integration & Unit Tests:** Chain Jobs 1–4 locally on a small sample dataset; verify `P_del` math, `pairs` vs. `stripes` parity, and sort order.
  * **Phase 3 (Day 5) — AWS EMR Deployment (20% Corpus):** Upload JAR & Stop Words to S3; run on 20% corpus; tune memory (`mapreduce.map.memory.mb`, `mapreduce.reduce.memory.mb`) and reducer count.
  * **Phase 4 (Day 6) — Full Run (100% Corpus) & Final Report:** Execute 100% corpus pipeline, run 4-way statistics & 10-pair analysis, finalize `README` and submission zip.
