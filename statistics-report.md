# Statistics Report: Mapper-to-Reducer Traffic, With and Without Local Aggregation

## Setup

- Input: a 64 MiB block-aligned slice of the Google 3-gram English corpus (`s3://dsp-assignment-2-262171960391/lab-input/3gram-slice.seq`), 6,828,172 input records.
- Cluster: EMR emr-5.36.0, 1 master and 2 core machines.
- Each configuration was run once with the same code. Local aggregation means the combiner in Jobs 1 and 2. In Job 4 the pairs implementation always uses a combiner, so the toggle changes only Jobs 1 and 2.
- N0 = 412,592, N1 = 411,848, N = 824,440 in all four runs.
- The final output has 5,244 rows in all four runs. The pairs and stripes outputs have identical keys and the probabilities differ by at most 1.11e-16 (floating-point rounding).

How the numbers were taken from the Hadoop counters:

- **Records**: "Reduce input records" is the number of key-value records that arrived at the reducers after local aggregation. "Map output records" is what the mappers produced before it.
- **Size**: "Map output materialized bytes" is the size of the data that was shuffled to the reducers (compressed, after the combiner if there is one).
- **Different keys**: "Reduce input groups".

Job 3 is a map-only job (map-side join) and sends nothing to reducers, so it is not in the tables.

## Pairs

| Job | Metric | With local aggregation | Without local aggregation |
|---|---|---|---|
| 1 (trigram counts) | Map output records | 219,460 | 219,460 |
| | Records sent to reducers | 11,081 | 219,460 |
| | Shuffled bytes | 158,058 | 937,201 |
| | Different keys | 5,541 | 5,541 |
| 2 (frequency of frequencies) | Map output records | 16,621 | 16,621 |
| | Records sent to reducers | 1,749 | 16,621 |
| | Shuffled bytes | 22,660 | 107,025 |
| | Different keys | 791 | 791 |
| 4 (conditional probability) | Map output records | 10,488 | 10,488 |
| | Records sent to reducers | 10,382 | 10,382 |
| | Shuffled bytes | 213,627 | 213,627 |
| | Different keys (prefix groups) | 4,920 | 4,920 |

## Stripes

| Job | Metric | With local aggregation | Without local aggregation |
|---|---|---|---|
| 1 (trigram counts) | Map output records | 219,460 | 219,460 |
| | Records sent to reducers | 5,166 | 219,460 |
| | Shuffled bytes | 142,072 | 1,051,265 |
| | Different keys | 5,166 | 5,166 |
| 2 (frequency of frequencies) | Map output records | 12,219 | 12,219 |
| | Records sent to reducers | 16 | 12,219 |
| | Shuffled bytes | 22,610 | 139,969 |
| | Different keys | 4 | 4 |
| 4 (conditional probability) | Map output records | 5,244 | 5,244 |
| | Records sent to reducers | 5,244 | 5,244 |
| | Shuffled bytes | 133,683 | 133,683 |
| | Different keys (prefix groups) | 4,920 | 4,920 |

## Full corpus (100%): stripes with local aggregation

The tables above isolate the combiner effect on a fixed small load. The submitted knowledge base is the output of the full-corpus pairs run. The production-scale stripes run below (`impl.style=stripes`, `use.combiner=true`) is reported here for the statistics. They are not comparable with the slice table: the input is about 1,800 times larger and the cluster has 7 core machines instead of 2.

- Input: the full corpus `s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data` (122.3 GB), 12,368,376,963 input records.
- Cluster: EMR `emr-5.36.0`, 1 master and 7 core `m4.large` machines, 14 reducers (2 × (8 − 1)).
- N0 = 597,883,785, N1 = 598,094,764, N = 1,195,978,549.
- Final output: 6,347,563 rows over 2,353,859 prefixes.

| Job | Metric | Value |
|---|---|---|
| 1 (trigram counts) | Map output records | 250,575,732 |
| | Records sent to reducers | 5,849,726 |
| | Shuffled bytes | 184,867,414 |
| | Different keys (prefixes) | 2,354,204 |
| 2 (frequency of frequencies) | Map output records | 10,189,852 |
| | Records sent to reducers | 196 |
| | Shuffled bytes | 1,081,842 |
| | Different keys | 14 |
| 4 (conditional probability) | Map output records | 6,347,563 |
| | Records sent to reducers | 6,347,563 |
| | Shuffled bytes | 130,781,644 |
| | Different keys (prefix groups) | 2,353,859 |

Additional Job 1 counters: map output bytes 10,783,534,347; combiner input 250,575,732, output 5,849,726; spilled records 11,699,452; CPU time 47,456,060 ms; GC time 2,244,044 ms. Job 4 spilled 12,695,126 records. Job times on the 8-machine cluster: Job 1 1 h 34 m 39 s, Job 2 56 s, Job 3 42 s, Job 4 1 m 03 s; the whole step took 1 h 37 m 43 s.

## Full corpus: pairs with local aggregation

One run on the whole corpus (12,368,376,963 input records, about 122 GB), pairs implementation with local aggregation, 1 master and 7 core machines, 14 reducers, step time 1 h 33 min. N0 = 597,883,785, N1 = 598,094,764, N = 1,195,978,549. The final output has 6,347,563 rows. A run without local aggregation was not made on the full corpus, because it was expected to cost about twice as much and the comparison is already shown on the slice above.

| Job | Metric | With local aggregation |
|---|---|---|
| 1 (trigram counts) | Map output records | 250,575,732 |
| | Records sent to reducers | 12,706,809 |
| | Shuffled bytes | 196,365,775 |
| | Different keys | 6,354,061 |
| 2 (frequency of frequencies) | Map output records | 19,059,419 |
| | Records sent to reducers | 79,399 |
| | Shuffled bytes | 1,072,875 |
| | Different keys | 16,708 |
| 4 (conditional probability) | Map output records | 12,695,126 |
| | Records sent to reducers | 10,807,593 |
| | Shuffled bytes | 208,364,485 |
| | Different keys (prefix groups) | 2,353,859 |

## Observations

- **Local aggregation in Job 1** cuts the records sent to the reducers by about 20 times for pairs (219,460 to 11,081) and about 42 times for stripes (219,460 to 5,166), and the shuffled bytes by about 6 times for pairs and 7 times for stripes. The number of keys does not change, because the combiner only merges values of the same key.
- **Local aggregation in Job 2** cuts the records by about 10 times for pairs and by almost 760 times for stripes (12,219 to 16), because a stripe holds all counts of a key in one record.
- **Job 4 is the same in both modes.** The pairs implementation always runs a combiner there (10,488 records in, 10,382 out), and the stripes implementation does not use one.
- **Stripes send fewer records than pairs** (5,166 against 5,541 keys in Job 1, and 5,244 against 10,488 map output records in Job 4). Pairs in Job 4 send two records per trigram: a marker record that carries the probability to compute the prefix sum, and the trigram record itself. Stripes need no marker.
- **Stripes records are larger.** The map output bytes in Job 1 are 9,598,242 for stripes against 5,881,307 for pairs, because every stripe carries its whole map. After shuffling, the sizes are close (142,072 and 158,058 bytes with aggregation).
- **The corpus is a small slice.** Absolute numbers are small. The ratios are the useful part, and in the full-corpus run with local aggregation (pairs) Job 1 sent 12,706,809 records out of 250,575,732 map output records, a similar ratio of about 20 times.
- **The combiner ratios hold at full scale.** The stripes full-corpus run reduces Job 1 traffic from 250,575,732 map output records to 5,849,726 records at the reducers (about 43 times, against 42 times on the slice), and Job 2 from 10,189,852 to 196 records (about 52,000 times), because one stripe already carries every count of a key. Shuffled bytes stay small relative to the map output: 184.9 MB for Job 1 and 1.1 MB for Job 2.
- **Stripes vs. pairs at full scale.** With the same combiner, stripes send 5,849,726 records to the Job 1 reducers against 12,706,809 for pairs, about 2.2 times fewer, while the stripe map output is larger (10.78 GB) because each record carries a whole map. This is the same trade-off seen on the slice.
- **Job 4 is the only job where every trigram reaches a reducer.** Stripes use no combiner there, so all 6,347,563 rows are shuffled; the bytes are still lower than Job 1's (130.8 MB against 184.9 MB) because a trigram record is much smaller than a stripe.
