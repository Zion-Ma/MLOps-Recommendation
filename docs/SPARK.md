# Spark environment

Captured from `pyspark --version` on 2026-12-05 (installed via `pip install -e ".[spark]"`).

| Component | Version |
|-----------|---------|
| Spark     | 3.5.10  |
| Scala     | 2.12.18 |
| Java      | OpenJDK 64-Bit Server VM 17.0.19 (Temurin) |

## Kafka connector

Use the Scala 2.12 build matching the Spark version exactly:

```
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10
```

## Java note

Spark 3.5 supports Java 8/11/17. The machine's default JDK is Temurin 24, which Spark 3.5
does not support, so point `JAVA_HOME` at 17 before running Spark:

```bash
export JAVA_HOME=$(/usr/libexec/java_home -v 17)
```

## Install and smoke test

```bash
pip install -e ".[spark]"
pytest tests/test_spark_smoke.py
```

`pyspark` is an optional extra (`spark`) and is not part of the main dependencies; the smoke
test is skipped when it is not installed.

## Point-in-time features: results

`pipelines/spark/build_features_spark.py` rebuilds the ranking features from raw MIND TSVs with
no label leakage (popularity and affinity use only clicks strictly before the impression;
history counted once per user, from each user's earliest impression). The ranker was trained on
the Spark **train** output and evaluated on the Spark **dev** output with the existing ranker
code (`train_ranker`, `evaluate_ranker`); model saved to `models/ranker_pit.txt`
(`models/ranker.txt` untouched). Script: `pipelines/spark/train_eval_pit.py`; raw metrics in
`reports/ranker_pit_metrics.json`.

### Data and runtime

| | Old pipeline | Spark pipeline |
|---|---|---|
| Source | Postgres ORM, per-user queries | Raw MIND TSVs |
| Training rows | 49,995 (1,376 groups), capped at 50K impression events | 5,843,444 (156,965 groups) |
| Evaluation rows | 9,840 (275 groups), random 20% of groups | 2,740,998 (73,152 groups), MIND dev |
| Feature build time | 30.4 s for 49,988 rows (one run, `time`, `--limit 50000`, local Docker Postgres) | train 15.9 s, dev 10.4 s (local[*], same MacBook) |
| Throughput | ~1,650 rows/s | ~367K rows/s (train), ~264K rows/s (dev) |
| LightGBM fit | n/a | 9.7 s |

Per row, the Spark job is roughly 150-220x faster (≈1.6K vs 264-367K rows/s), and it also
removes the 50K cap. Caveats: the old timing is a single run; it excludes loading MIND into
Postgres first (the Spark job reads the TSVs directly), so the end-to-end gap is larger; and
Spark was not timed on a 50K-row slice, so the comparison is throughput, not same-size runtime.

### Ranking quality (NDCG@10)

| Model | NDCG@10 | MRR | Recall@50 |
|---|---|---|---|
| **Spark features, trained on train, evaluated on dev** | **0.363** | 0.321 | 0.938 |
| Random baseline (dev) | 0.287 | 0.246 | 0.903 |
| Popularity baseline (dev, `article_popularity`) | 0.352 | 0.315 | 0.930 |
| Old pipeline (superseded) | 0.750 | 0.749 | 0.973 |

**The 0.750 and 0.363 are not comparable.** The old number came from a random 20% split of
impression groups out of a 50K-row sample, with leaky features: popularity and user history
included clicks that happened after the impression (`count_clicks_by_article` and
`list_clicks_for_user` have no timestamp filter). Train and validation groups were drawn at
random from the same time window, so users and articles overlap, and the validation set was
only 275 groups. The new number is a
time-based split (dev is later than train), on 73K groups, with point-in-time features. Different
split, different features, different sample size.

The comparison that is meaningful is against baselines on the same split: the ranker beats
random by +0.077 NDCG@10 and the popularity baseline by only +0.011. Feature gain is split
between `article_popularity` and `user_category_affinity`; the three retrieval scores and
`article_age_hours` are constant in this data, so the model cannot use them.

### Caveats

- Retrieval scores are 0.0 and article age is null in training data (as in the old data), so
  this only tests the two behavioral features. Real gains need the retrieval signals.
- Dev features are computed from dev data only: popularity counts dev-period clicks and
  history, not train-period clicks. Train and dev popularity therefore have different scales.
- Single run, no hyperparameter tuning, one seed.

## Streaming: trending articles

`pipelines/spark/stream_popularity.py` reads `user-events`, keeps clicks and counts them per article in 1 hour windows that slide every 5 minutes, with a 10 minute watermark. Run it with Kafka and Redis up:

```bash
make stream-popularity
```

Redis holds the newest complete window in the hash `trending:1h` (article id -> clicks) and its end in `trending:1h:window_end`, both with a 2 hour TTL. Counts are absolute, so a re-run micro-batch writes the same values. The checkpoint is in `data/checkpoints/trending_1h`; delete it to start again from the earliest offset.

- **`event_time` is wall clock.** The API and the replay script stamp events when they create them; MIND timestamps are not sent.
- A window is published only after events 10 minutes past its end arrive. With no traffic nothing new is published and the keys expire.
- `dropped_by_watermark` counts partial aggregate rows, not events: one late click can add 12, one per window it falls in.

### Live run (2026-12-07, one MacBook)

The job first read 600,204 messages already in the topic, then followed a 30,000 event replay at 20/s (`run_id` `stream-1`).

| Check | Result |
|---|---|
| SIGKILL, 60 s down, restart | Same query id, resumed at batch 17 and read the 1,845 waiting messages |
| One click dated a day old | `dropped_by_watermark=12` in one batch, 0 otherwise |
| Window ending 21:15 UTC, Redis vs Postgres clicks | identical: 165 articles, 480 clicks |
| Steady-state batch duration | about 1 s per 600 messages |
| State rows | up to 9,779 during the backlog, 2,947 at the end |

The Redis comparison covers a window that spans the restart. A re-run of an already written micro-batch was not forced.

### Flags

`--window`, `--slide` and `--watermark` default to 1 hour, 5 minutes and 10 minutes. Pass them with `make stream-popularity ARGS="--window '5 minutes' --slide '1 minute' --watermark '30 seconds'"`. Use a new `--checkpoint` directory when changing them. `--starting-offsets` (default `earliest`) applies only to an empty checkpoint. The Redis keys keep the name `trending:1h` whatever the window length.

## Streaming drill with shortened windows (2026-12-07)

**This drill used shortened windows: 5 minute window, 1 minute slide, 30 second watermark.** Its timings do not describe the 1 hour / 5 minute / 10 minute defaults.

1,200,000 replayed events (`run_id` `stream-2`) at 2,000/s for 600 s, one MacBook, 30 s trigger, new checkpoint starting at `latest`. Five minutes in, the job was SIGKILLed (no processes survived) and started again from the checkpoint about 30 s later.

| Measure | Result |
|---|---|
| Redis vs SQL (`user_events` clicks, same window) | **10 of 10 published windows identical**, article by article (5 full, 5 partial at the start) |
| Last window, ending 21:59 UTC | 785 articles, 22,426 clicks in both |
| Events acked / rows in `user_events` | 1,200,000 / 1,200,000 |
| Input rate | 2,000 events/s; the job kept up |
| Processing rate within a batch, median | about 29,800 rows/s |
| Batch duration p50 / p95 / max | 1.7 s / 3.7 s / 5.6 s (21 batches with input) |
| Delay from `event_time` to Redis write p50 / p95 / max | 100.5 s / 137.3 s / 151.7 s |
| Recovery: restart to first Redis write | 10.8 s (40.9 s after the kill, including the downtime) |
| Recovery: restart to backlog processed | about 24 s |
| Rows dropped by the watermark | 0 |

- **Delay** is measured per click, to the first Redis write of a window containing it (42,379 clicks). The 2,793 clicks after the last published window are excluded: no later events arrived to close their windows. The delay includes waiting for the window to end, the watermark and the 30 s trigger.
- **Batch duration** percentiles come from only 21 batches, and the batch interrupted by the kill logged nothing.
- Windows were captured by polling Redis every 0.5 s, and SQL counts were taken after the database consumers reached lag 0.
- This was one run with one kill. It does not show that every possible crash point is safe.
