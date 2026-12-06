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
| Old pipeline (docs/RESULTS.md) | 0.750 | 0.749 | 0.973 |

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
