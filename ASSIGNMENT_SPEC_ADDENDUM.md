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
* **Stop Words:** Filter records using the provided English stop-words list distributed via Hadoop `DistributedCache` (or S3 URI).

---

### **Job 1: Corpus Ingestion, Filtering & Two-Way Partitioning (`Part 0` / `Part 1`)**
* **Input:** Google Ngrams (`ngram \t year \t occurrences \t pages \t books`) + Stop Words file.
* **Map Phase:**
  * Parse each input record and validate token structure (3 words, alphabetical characters, valid integer counts).
  * Filter out trigrams containing Stop Words (according to final confirmed specification).
  * Assign each record/occurrence deterministically or pseudo-randomly to **Part 0** or **Part 1** (balanced 50/50 split).
  * Emit:
    * **`pairs` mode:** Key: `Text("w1 w2 w3")`, Value: `Text("0:<occurrences>")` or `Text("1:<occurrences>")`.
    * **`stripes` mode:** Key: `Text("w1 w2")`, Value: `StripeWritable` mapping `w3 -> (0:<occ> | 1:<occ>)` (or equivalent).
  * Track total corpus tokens `N0`, `N1` (`N = N0 + N1`) via Hadoop Custom Counters (`Counters.TOTAL_N0`, `Counters.TOTAL_N1`).
* **Combiner Phase (Toggleable via `-Duse.combiner=true|false`):**
  * Locally aggregate `r0` (sum of Part 0 occurrences) and `r1` (sum of Part 1 occurrences) per trigram/stripe on each mapper node to minimize network shuffle overhead.
* **Reduce Phase:**
  * Sum all `r0` and `r1` values for each unique trigram `(w1, w2, w3)` (with `r0 >= 0`, `r1 >= 0`, `r0 + r1 > 0`).
  * Emit:
    * Key: `Text("w1 w2 w3")` (or `Text("w1 w2")` with stripe in `stripes` mode, normalized before Job 2/3)
    * Value: `Text("r0,r1")`

---

### **Job 2: Frequency-of-Frequencies (`N_r`) & Cross-Count (`T_r`) Aggregation**
* **Input:** Output of Job 1 (`"w1 w2 w3" \t "r0,r1"`).
* **Map Phase:**
  * For every trigram with counts `(r0, r1)`:
    1. For **Part 0** (appeared `r0` times in Part 0, `r1` times in Part 1):
       * Emit Key: `LongWritable(r0)`, Value: `Text("PART0:1," + r1)` *(+1 to $N_{r_0}^0$, +$r_1$ to $T_{r_0}^{01}$)*
    2. For **Part 1** (appeared `r1` times in Part 1, `r0` times in Part 0):
       * Emit Key: `LongWritable(r1)`, Value: `Text("PART1:1," + r0)` *(+1 to $N_{r_1}^1$, +$r_0$ to $T_{r_1}^{10}$)*
* **Combiner Phase (Toggleable via `-Duse.combiner=true|false`):**
  * Pre-aggregate `(N_r^0, T_r^{01}, N_r^1, T_r^{10})` locally per frequency `r` before shuffle.
* **Reduce Phase:**
  * For each frequency key `r`, sum all contributions to obtain exact global statistics:
    * `N_r^0`: Distinct trigrams occurring `r` times in Part 0.
    * `N_r^1`: Distinct trigrams occurring `r` times in Part 1.
    * `T_r^{01}`: Total occurrences in Part 1 of trigrams that appeared `r` times in Part 0.
    * `T_r^{10}`: Total occurrences in Part 0 of trigrams that appeared `r` times in Part 1.
  * Emit: Key: `LongWritable(r)`, Value: `Text("N_r^0,N_r^1,T_r^{01},T_r^{10}")`.

---

### **Job 3: Deleted Estimation Probability Calculation (Reduce-Side Join)**
* **Input:**
  1. Trigram counts from Job 1 (`"w1 w2 w3" \t "r0,r1"`).
  2. Frequency parameter table from Job 2 (`r \t "N_r^0,N_r^1,T_r^{01},T_r^{10}"`), plus total corpus size `N` passed via Hadoop `Configuration`.
* **Execution Strategy (Reduce-Side Join keyed by `r`):**
  * Guarantees 100% scalability without storing `r -> list of n-grams` in memory:
    * Tag Job 2 records with `0` (parameter metadata) and Job 1 trigram records with `1` (data).
    * Secondary sort by `(r, tag)` so the parameter tuple `(N_r^0, N_r^1, T_r^{01}, T_r^{10})` always arrives first at the Reducer for key `r`.
  * Compute Deleted Estimation probability:
    $$P_{del}(w_1, w_2, w_3) = \frac{T_r^{01} + T_r^{10}}{N \cdot (N_r^0 + N_r^1)}$$
  * Handle edge cases where `N_r^0 + N_r^1 == 0` safely to avoid division by zero.
  * Emit: Key: `Text("w1 w2 w3")`, Value: `DoubleWritable(probability)`.

---

### **Job 4: Secondary Sort & Final S3 Output Generation**
* **Input:** Output of Job 3 (`"w1 w2 w3" \t probability`).
* **Required Output Order:**
  1. `w1 w2` **ascending** (lexicographical)
  2. `P(w1, w2, w3)` **descending**
* **`pairs` Mode (Value-to-Key Secondary Sort):**
  * **Composite Key (`TrigramProbKey implements WritableComparable<TrigramProbKey>`):**
    * Fields: `String w1`, `String w2`, `String w3`, `double probability`.
    * `compareTo()`: (1) `w1` ASC, (2) `w2` ASC, (3) `probability` DESC (`Double.compare(other.probability, this.probability)`), (4) `w3` ASC (tie-breaker).
  * **Custom Partitioner (`PrefixPartitioner extends Partitioner<TrigramProbKey, NullWritable>`):**
    * Hashes **only** `(w1, w2)` (`Objects.hash(key.w1, key.w2)`) so all trigrams sharing the same bigram prefix route to the same Reducer.
* **`stripes` Mode:**
  * Group by `(w1, w2)` in the Reducer (holding $H_{sum}$ / `w3 -> probability` map in memory), sort entries by `probability` descending, and emit in order.
* **Final Output Line Format:** `w1 w2 w3 \t <probability>`.

---

## 3. Technical Interfaces (Contract Between Member A & Member B)

| Stage | Path on S3 / HDFS | Key Format (`Text` / `Writable`) | Value Format (`Text` / `Writable`) | Metadata / Counters |
| :--- | :--- | :--- | :--- | :--- |
| **Job 1 Output** | `s3://<bucket>/tmp/job1_counts/` | `Text`: `"w1 w2 w3"` | `Text`: `"r0,r1"` | `Counters.TOTAL_N0`, `Counters.TOTAL_N1` |
| **Job 2 Output** | `s3://<bucket>/tmp/job2_params/` | `LongWritable`: `r` | `Text`: `"N_r^0,N_r^1,T_r^{01},T_r^{10}"` | — |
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
  * Build a synthetic test corpus (100–500 lines) with hand-calculated expected values for `r0`, `r1`, `N_r`, and `T_r` (including edge cases where `r0 = 0` or `r1 = 0`).
  * Validate memory footprint and Combiner efficiency locally.

### **Member B: Estimation Join, Secondary Sort, EMR Orchestration & Reports (`Jobs 3 & 4` + AWS)**
* **Core Modules:**
  * `Job3_DeletedEstimation`: Reduce-side join combining trigram frequencies with `(N_r, T_r)` parameters to compute `P_del`.
  * `Job4_SecondarySort`: `TrigramProbKey`, `PrefixPartitioner` (`pairs` mode), in-reducer stripe sorting (`stripes` mode), and final output formatting.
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

Before launching the full-scale 100% EMR run, verify with course staff (Idan / Meni):
1. **50/50 Split Granularity:** Line-level/record-level split vs. splitting occurrence counts within each trigram.
2. **Definition of `r` in `P_del`:** Whether `r` for a trigram is evaluated using total count `r = r0 + r1` or separately per half (`r0` and `r1`).
3. **Output Probability Type:** Joint probability `P_del(w1, w2, w3)` vs. conditional probability `P(w3 | w1, w2)`.
4. **Stop Words Rule:** Filter trigram if *any* word is a stop word vs. only if the `(w1, w2)` bigram contains a stop word (PDF says *"remove all bigram that contain stop words"*).

---

## 7. Local Development Setup & Schedule

* **Recommended Local Environment:** Use **WSL2 (Ubuntu)** or **Docker** (Linux container with Java + Maven + Hadoop 2.6.0) rather than native Windows, to avoid `winutils.exe` issues and match AWS EMR.
* **Milestones:**
  * **Phase 1 (Days 1–2) — Setup & Local Prototyping:** Maven project (`pom.xml` with Hadoop 2.6.0 & AWS SDK), `Job 1 & 2` (Member A), `Job 3 & 4` (Member B).
  * **Phase 2 (Days 3–4) — Local Integration & Unit Tests:** Chain Jobs 1–4 locally on a small sample dataset; verify `P_del` math, `pairs` vs. `stripes` parity, and sort order.
  * **Phase 3 (Day 5) — AWS EMR Deployment (20% Corpus):** Upload JAR & Stop Words to S3; run on 20% corpus; tune memory (`mapreduce.map.memory.mb`, `mapreduce.reduce.memory.mb`) and reducer count.
  * **Phase 4 (Day 6) — Full Run (100% Corpus) & Final Report:** Execute 100% corpus pipeline, run 4-way statistics & 10-pair analysis, finalize `README` and submission zip.
