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
