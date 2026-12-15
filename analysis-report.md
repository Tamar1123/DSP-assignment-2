# Analysis Report: Top-5 Next Words for 10 Word Pairs

## Setup

- Input: the full Google 3-gram English corpus (about 122 GB), processed on EMR with the pairs implementation and local aggregation enabled.
- Output: one row per trigram, `w1 w2 w3 <tab> P(w3 | w1 w2)`. The probability is the deleted-estimation probability of the trigram, normalized so that the probabilities of all trigrams sharing the same prefix `w1 w2` sum to 1.
- The final knowledge base has 6,347,563 trigrams over 2,353,859 distinct prefixes. 214,782 prefixes have at least 5 different next words.
- Words are case-sensitive, so "Publications" and "publications" are different words.
- The ten pairs below were chosen from prefixes with at least 5 next words, to cover different domains and different kinds of behavior: a technical term, proper names, everyday phrases, an idiom, and archaic English. The probabilities are rounded to four decimals.

## The ten pairs

| # | Pair | Next words (top 5) with probability | Distinct next words |
|---|---|---|---|
| 1 | Hilbert space | H 0.6430, X 0.0804, theory 0.0662, V 0.0616, structure 0.0375 | 10 |
| 2 | Conde Nast | Publications 0.5627, Traveler 0.2678, publications 0.0521, magazines 0.0254, Press 0.0226 | 10 |
| 3 | sodium citrate | solution 0.6163, buffer 0.2194, dihydrate 0.0580, buffers 0.0251, added 0.0248 | 9 |
| 4 | Raney nickel | catalyst 0.6840, desulfurization 0.1022, catalysts 0.0942, gives 0.0718, gave 0.0479 | 5 |
| 5 | parking lots | near 0.2112, outside 0.1722, adjacent 0.1345, filled 0.1090, surrounding 0.1027 | 9 |
| 6 | famous speech | delivered 0.4806, given 0.1594, denouncing 0.1205, beginning 0.1148, declaring 0.0631 | 6 |
| 7 | apolipoprotein E | genotype 0.2797, gene 0.1690, type 0.1361, allele 0.0829, polymorphism 0.0696 | 13 |
| 8 | great idea | came 0.3597, struck 0.1265, comes 0.1120, occurred 0.1038, man 0.0713 | 9 |
| 9 | hearts like | thine 0.3946, theirs 0.1101, stone 0.1045, English 0.0550, stones 0.0533 | 11 |
| 10 | Royal Liverpool | Philharmonic 0.5612, Hospital 0.1646, University 0.1148, Golf 0.1110, Infirmary 0.0484 | 5 |

## Judgment per pair

1. **Hilbert space.** Reasonable. "Hilbert space H", "X" and "V" are the usual names of spaces in mathematical texts, and "theory" and "structure" are natural continuations. The single letters appear because our tokenization keeps one-letter words.
2. **Conde Nast.** Reasonable. "Publications" and "Traveler" are the company name and its best-known magazine. The lowercase "publications" takes a separate share of the probability because words are case-sensitive.
3. **sodium citrate.** Reasonable. "Solution" and "buffer" are the common chemistry uses, and "dihydrate" is a standard form of the compound.
4. **Raney nickel.** Reasonable. "Catalyst" dominates, as expected for a hydrogenation catalyst, and "desulfurization" is a known use. "Gives" and "gave" are plausible verbs. Only 5 next words were seen, so the distribution is based on little evidence.
5. **parking lots.** Reasonable. "Near", "outside", "adjacent" and "surrounding" are the locative words that typically follow the phrase, and "filled" is a natural verb ("parking lots filled"). The probability is spread over several plausible words, with no dominant one.
6. **famous speech.** Reasonable. "Delivered" and "given" are the usual verbs, and "denouncing", "beginning" and "declaring" start the descriptive phrases that follow a named speech. The mix of political verbs shows the topic bias of a corpus made of books.
7. **apolipoprotein E.** Reasonable. "Genotype", "gene", "allele" and "polymorphism" are the biomedical vocabulary around this protein. "Type" most likely comes from "E type" or from a later phrase and is the least informative.
8. **great idea.** Reasonable. "Came", "struck", "comes" and "occurred" are the verbs of the idioms "the great idea came to me" and "struck me". "Man" is the weakest prediction, probably from "great idea man".
9. **hearts like.** Reasonable, and it shows the age of the corpus. "Hearts like thine" is archaic English, which dominates because the corpus includes old books. A modern system would not expect "thine".
10. **Royal Liverpool.** Reasonable. "Philharmonic", "Hospital", "University", "Golf" and "Infirmary" are real institutions named after Royal Liverpool.

Overall, in all ten cases the top prediction is sensible, and the ranking of the top-5 matches common usage. The weak points are tokenization artifacts (single letters) and case-sensitivity, not the probability estimate itself.

## A note on foreign-language text

The corpus contains books in other languages, so many prefixes are not English. For example, in the French prefix "la chute" the word "d" comes from "d'" split at the apostrophe, and the Spanish prefix "por que" has a flat distribution (the top word has only 0.17). The system handles such prefixes like any other, since it does not know the language. We did not use them among the ten pairs, because the assignment is about English word prediction.

## A limitation: very frequent trigrams get no probability

Deleted estimation looks up, for each trigram, the parameters of r, the sum of its counts in the two halves of the corpus. The parameters are built from how many trigrams have exactly r occurrences in each half. For very large r there is no trigram with exactly that count, so the denominator `N0_r + N1_r` is zero and the estimate is undefined. The job skips such trigrams, and the counter `ZERO_DENOMINATOR_TRIGRAMS` recorded 6,498 of them.

These are the most frequent trigrams of the corpus, for example:

| Trigram | Count in half 0 | Count in half 1 |
|---|---|---|
| New York City | 1,585,990 | 1,602,630 |
| World War II | 1,242,977 | 1,255,133 |
| New York Times | 1,059,352 | 1,007,021 |

The effect is visible in the prefix "New York", which has 8,440 different next words. The probabilities of the missing trigrams ("City", "Times", "State") are absent, and the normalization spreads the whole probability mass over the remaining rare words. The top-5 for "New York" is therefore wrong: banks 0.0060, Giants 0.0058, Volunteers 0.0045, bank 0.0042, Observer 0.0039. The correct top-5 would be City, Times and State.

This does not affect the ten pairs above, because all of their trigrams have small counts. It affects any prefix that contains a very frequent trigram. It is a property of the method with the r definition we were told to use, and a smoothing or back-off for very large r would be needed to fix it.

## Run details

- 1 master and 7 core machines, 14 reducers, step time 1 h 33 min.
- Counts of the two halves: N0 = 597,883,785, N1 = 598,094,764, N = 1,195,978,549.
- Local aggregation in Job 1 reduced the records sent to the reducers from 250,575,732 to 12,706,809.
- Verification: prefixes in ascending order, probabilities descending within each prefix, prefix sums between 0.99999999999998634 and 1.0000000000000109, no zero or non-finite probabilities.
