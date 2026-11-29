# Ranking English word continuations with Hadoop

## The problem

Given two English words, produce a ranked list of observed third words from the Google Books trigram corpus. The input is a collection of yearly occurrence counts. The output is a reusable table of trigrams and scores. At 218.1 GB, putting every trigram into a single in-memory dictionary would defeat the purpose of the distributed computation.

The statistical problem is most apparent for rare phrases. Seeing a phrase once says little about how often it will recur. Deleted estimation pools phrases with similar counts, measures how often members of each pool occur in the other half of the corpus, and uses that evidence to score a phrase.

A query such as **WHERE ARE** can have many plausible continuations. The offline job must give them comparable scores and write them next to one another so a later consumer can read the alternatives in rank order. A corpus row supplies a trigram, a year and an occurrence count. Many rows can therefore describe the same three words. Counting rows as though each represented one phrase occurrence would give years equal weight regardless of how often the phrase appeared.

The computational constraint is as important as the estimator. A reducer can combine information delivered under a key, but a trigram, a frequency bin and a two-word prefix are three different keys. The architecture changes the key as information becomes available. This avoids keeping the whole vocabulary or every continuation of every prefix in one mapper.

## Four-job MapReduce architecture

![Four Hadoop jobs and the change in reducer input records when map-side counts are combined](assets/architecture.svg)

## What crosses each shuffle

| Job | Grouping key | What the reducer produces |
| --- | --- | --- |
| [1 · Count](src/main/java/Step1.java) | Trigram, plus a separate corpus-total key | Total occurrences and separate counts for the two random halves. A yearly input record and its entire occurrence count go into one half. |
| [2 · Pool](src/main/java/Step2.java) | Half and frequency bin | Number of distinct trigrams in each bin and their summed occurrences in the opposite half. The job also passes on the trigram-to-frequency mapping. |
| [3 · Score](src/main/java/Step3.java) | Frequency bin | Join the bin statistics with each member trigram to assign its deleted-estimation score. |
| [4 · Rank](src/main/java/Step4.java) | Two-word prefix | Group continuations, sort by decreasing score and break ties by the third word. The supplied job uses one final reducer. |

For a frequency bin, divide the two cross-half occurrence totals by the combined number of types and by the total retained corpus count. This gives a **joint trigram score**. Sorting within a prefix gives a next-word ranking. The output values need not sum to one within that prefix. The input filter checks the bundled English stop-word list, and the random half assignment makes exact scores run-dependent.

For a concrete lookup, the historical corpus run scored **WHERE ARE THE** at 1.0134 × 10⁻⁷, **WHERE ARE YOU** at 8.7501 × 10⁻⁸ and **WHERE ARE WE** at 6.1409 × 10⁻⁸. The upper-case forms survive because the stop-word lookup is case-sensitive. Normalizing case before filtering would change which phrases enter the table.

### A worked frequency bin

Consider an illustrative corpus with 1,000 retained occurrences. Suppose eight trigram types occur twice in the first half and together occur twelve times in the second half. Looking in the opposite direction, suppose six types occur twice in the second half and together occur nine times in the first. The cross-half estimate for the frequency-two bin is **(12 + 9) / ((8 + 6) × 1,000) = 0.0015**. The numerator measures how much evidence recurs across halves. The type count converts that evidence to an average per member, and the corpus count converts the average to a probability scale.

The reducer can calculate this quantity from totals. It does not need to retain the text of all fourteen bin memberships in memory while adding the statistics. The subsequent join still needs the original trigram keys so that consumers receive a word-level result. Candidates assigned the same bin score can tie. The final comparator first orders the prefix, then compares scores numerically in descending order and finally compares third words lexically.

### What the input partition means for a rare phrase

For a yearly row with occurrence count 30, the first mapper randomly assigns all 30 occurrences to one half. A second row for the same trigram can land in either half. That choice operates at the record level, so a trigram recorded in only one year can have all its observed mass on one side. Pooling evidence across *other* trigrams in the same frequency class is what allows held-out estimation to say anything about such sparse events. A rerun can move rows between halves and change the estimated scores of tied or rare continuations.

## Results from the 218 GB corpus run

| Recorded EMR measurement | Without combiners | With combiners in jobs 1 and 2 |
| --- | ---: | ---: |
| Job 1 reducer input records | 4,490,889,434 | 90,614,691 |
| Job 2 reducer input records | 271,803,885 | 91,468,628 |
| End-to-end runtime | 243 minutes | 212 minutes |

Job 1 emits the same number of map records in both runs. Combining counts on the mapper side cuts the number reaching its reducers by **98.0%**. Jobs 3 and 4 still process the scored vocabulary, and the full run saves 31 minutes (12.8%). These counters measure records, so they cannot be read as byte totals.

![Example trigram output from the corpus run](assets/trigram-output.png)

### Why the record saving exceeds the time saving

The combiners add compatible counts on the machine where a mapper produced them. Repeated keys then cross the shuffle boundary in fewer records. In job 2 the reducer-input count falls by about 66.3%, compared with about 98.0% in job 1. The jobs manipulate different keys, so they offer different opportunities for local repetition. Later joins, sorting, input scans and job startup still have to run. Multiplying the first-job reduction by the full runtime would overstate the achievable speedup.

The output is most directly checked one prefix at a time. Read adjacent rows for that prefix, confirm scores decrease, and inspect the third words when two scores match. This verifies the ordering contract independently of judging whether a phrase sounds natural. Measuring predictive accuracy would require a separate collection of contexts with their true next words and a policy for contexts absent from the generated table.

## Build and run

Use JDK 8, Maven 3.9 and a Hadoop 2-compatible runtime. Stage 1 expects Hadoop SequenceFiles with LongWritable keys and Text values containing tab-separated trigram, year and occurrence count fields. Choose a fresh output directory for each job.

```bash
mvn package
jar=target/ProbabilityPrediction-1.0-SNAPSHOT.jar
hadoop jar "$jar" Step1 "$CORPUS_URI" "$OUTPUT_URI/stage-1"
hadoop jar "$jar" Step2 "$OUTPUT_URI/stage-1" "$OUTPUT_URI/stage-2"
hadoop jar "$jar" Step3 "$OUTPUT_URI/stage-2" "$OUTPUT_URI/stage-3"
hadoop jar "$jar" Step4 "$OUTPUT_URI/stage-3" "$OUTPUT_URI/stage-4"
```

The repository also includes the historical AWS EMR launcher. It takes an uploaded JAR URI, corpus URI and output prefix as arguments and requests a ten-instance cluster. The four stage entry points can run under Hadoop's local runner for offline checks.
