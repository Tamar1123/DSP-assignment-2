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

## Observations

- **Local aggregation in Job 1** cuts the records sent to the reducers by about 20 times for pairs (219,460 to 11,081) and about 42 times for stripes (219,460 to 5,166), and the shuffled bytes by about 6 times for pairs and 7 times for stripes. The number of keys does not change, because the combiner only merges values of the same key.
- **Local aggregation in Job 2** cuts the records by about 10 times for pairs and by almost 760 times for stripes (12,219 to 16), because a stripe holds all counts of a key in one record.
- **Job 4 is the same in both modes.** The pairs implementation always runs a combiner there (10,488 records in, 10,382 out), and the stripes implementation does not use one.
- **Stripes send fewer records than pairs** (5,166 against 5,541 keys in Job 1, and 5,244 against 10,488 map output records in Job 4). Pairs in Job 4 send two records per trigram: a marker record that carries the probability to compute the prefix sum, and the trigram record itself. Stripes need no marker.
- **Stripes records are larger.** The map output bytes in Job 1 are 9,598,242 for stripes against 5,881,307 for pairs, because every stripe carries its whole map. After shuffling, the sizes are close (142,072 and 158,058 bytes with aggregation).
- **The corpus is a small slice.** Absolute numbers are small. The ratios are the useful part, and in the full-corpus run with local aggregation (pairs) Job 1 sent 12,706,809 records out of 250,575,732 map output records, a similar ratio of about 20 times.
