# Ranking English word continuations with Hadoop

Given two English words, produce a ranked list of observed third words from the Google Books trigram corpus. The input is a collection of yearly occurrence counts. The output is a reusable table of trigrams and scores. At 218.1 GB, putting every trigram into a single in-memory dictionary would defeat the purpose of the distributed computation.

The statistical problem is most apparent for rare phrases. Seeing a phrase once says little about how often it will recur. Deleted estimation pools phrases with similar counts, measures how often members of each pool occur in the other half of the corpus, and uses that evidence to score a phrase.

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

## Where local aggregation paid off

| Recorded EMR measurement | Without combiners | With combiners in jobs 1 and 2 |
| --- | ---: | ---: |
| Job 1 reducer input records | 4,490,889,434 | 90,614,691 |
| Job 2 reducer input records | 271,803,885 | 91,468,628 |
| End-to-end runtime | 243 minutes | 212 minutes |

Job 1 emits the same number of map records in both runs. Combining counts on the mapper side cuts the number reaching its reducers by **98.0%**. Jobs 3 and 4 still process the scored vocabulary, and the full run saves 31 minutes (12.8%). These counters measure records, so they cannot be read as byte totals.

![Example trigram output from the corpus run](assets/trigram-output.png)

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
