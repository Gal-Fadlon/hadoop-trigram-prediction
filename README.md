# Trigram probability estimation with Hadoop

Four MapReduce jobs turn English Google Books trigram counts into ranked continuations. Given two words, the final output groups candidate third words by the prefix and orders them by their estimated probability.

![Excerpt of the original ranked trigram output](assets/trigram-output.png)

## Pipeline

1. Filter input records, split counts between two held-out partitions and accumulate trigram frequencies.
2. Aggregate the number of types in each frequency bin and their observed counts in the opposite partition.
3. Join those sufficient statistics with trigrams to compute deleted-estimation scores.
4. Partition by the two-word prefix and sort continuations by descending probability, breaking ties by the third word.

The first two stages can combine records locally before the shuffle. In the original EMR experiment on the 218.1 GB corpus, the first reducer stage received **90.6 million** records with local aggregation, down from **4.49 billion**. Overall runtime fell from **243 to 212 minutes**. The source uses a randomized corpus split, so scores can vary across runs.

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
