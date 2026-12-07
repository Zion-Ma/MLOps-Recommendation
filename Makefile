.PHONY: stream-popularity

# The connector version must match the pinned Spark version (docs/SPARK.md).
KAFKA_PACKAGE := org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10
VENV := $(CURDIR)/.venv

# Pass job flags with ARGS, e.g. ARGS="--window '5 minutes'".
# Needs Kafka and Redis running. Ctrl-C to stop; the checkpoint lets it resume.
stream-popularity:
	JAVA_HOME="$$(/usr/libexec/java_home -v 17)" PYSPARK_PYTHON="$(VENV)/bin/python" \
		"$(VENV)/bin/spark-submit" --master "local[*]" --packages $(KAFKA_PACKAGE) \
		pipelines/spark/stream_popularity.py $(ARGS)
