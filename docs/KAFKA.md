# Kafka (local development)

A 3-node Kafka 4.4.0 cluster in KRaft mode (no ZooKeeper), defined in `docker-compose.kafka.yml`.

> **Combined mode is for development only.** Each node here is both broker and controller. That is fine for dev, but not for production, where controllers should run on dedicated nodes so broker load or restarts don't disturb the metadata quorum. This setup also uses plaintext listeners with no authentication.

## Run

```bash
docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d kafka-init   # brokers + topic creation
docker compose -f docker-compose.yml -f docker-compose.kafka.yml stop kafka-1 kafka-2 kafka-3
```

From the host, bootstrap with `localhost:29092,localhost:39092,localhost:49092`. From other containers, use `kafka-1:19092,kafka-2:19092,kafka-3:19092`.

## Publishing from the API

`EVENTS_BACKEND` selects where `/events/*` writes: `postgres` (default, returns 201) or `kafka` (returns 202). In `kafka` mode the API still validates the user and article, then produces JSON to `user-events` keyed by the user's UUID, with `acks=all` and idempotence on. `KAFKA_BOOTSTRAP_SERVERS` defaults to the host ports above.

```bash
EVENTS_BACKEND=kafka uvicorn app.main:app
```

- A 202 means the event is queued in the API process, not yet stored by Kafka. Later failures are counted in `event_delivery_failures_total`.
- A full local queue returns 503.
- In `kafka` mode events reach Postgres only while the consumer below is running.

## Consuming into Postgres

`pipelines/kafka/event_consumer.py` (group `events-writer`) writes `user-events` to the `user_events` table. It needs the database schema to be migrated.

```bash
docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d --build events-consumer
```

**Delivery guarantee:** at-least-once delivery plus an idempotent write. Offsets are committed only after the database transaction commits and every dead-lettered message in the batch is acked. The row id is the message's `event_id` and the insert uses `ON CONFLICT DO NOTHING`, so a redelivered message never creates a second row.

**Dead-letter topic:** a message goes to `user-events.dlq` if it fails schema validation, or if the database refuses the row (for example an unknown article), so it can't block its partition. The original key and value are kept; the `error` and `source` headers give the reason and the origin `topic/partition/offset`.

**Failures:** if the DLQ write or the database commit fails, the consumer logs the error and exits with status 1 without committing. It has no restart policy, so start it again once the cause is fixed. On SIGTERM it finishes the current batch, commits and closes.

**Metrics** (port 9100 in each replica): `events_consumer_consumed_total`, `events_consumer_inserted_total`, `events_consumer_duplicates_skipped_total`, `events_consumer_dlq_total` and `events_consumer_lag{partition}`. Lag is not reported for a replica that has stopped.

### Partition split across 2 replicas

Compose runs 2 replicas. Kafka gives each partition to exactly one member of the group, so each replica gets 3 of the 6:

| Replica (by host) | Partitions |
|---|---|
| `172.19.0.7` | 0, 1, 2 |
| `172.19.0.6` | 3, 4, 5 |

Which replica gets which half can change on a rebalance. If one stops, the other takes all 6; more than 6 replicas would leave some idle.

Output of `kafka-consumer-groups.sh --bootstrap-server kafka-1:19092 --describe --group events-writer` (`-` means nothing has been written to that partition):

```text
GROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID                                   HOST
events-writer   user-events     0          -               0               -    rdkafka-3a98a790-1d2b-4ff3-8344-236e97ced330  /172.19.0.7
events-writer   user-events     1          -               0               -    rdkafka-3a98a790-1d2b-4ff3-8344-236e97ced330  /172.19.0.7
events-writer   user-events     2          2               2               0    rdkafka-3a98a790-1d2b-4ff3-8344-236e97ced330  /172.19.0.7
events-writer   user-events     3          -               0               -    rdkafka-f7d6a139-ba4b-461c-a7b0-532bce1cd769  /172.19.0.6
events-writer   user-events     4          -               0               -    rdkafka-f7d6a139-ba4b-461c-a7b0-532bce1cd769  /172.19.0.6
events-writer   user-events     5          2               2               0    rdkafka-f7d6a139-ba4b-461c-a7b0-532bce1cd769  /172.19.0.6
```

(The `CLIENT-ID` column is omitted.) Partition 5's two messages were hand-sent with the Java console producer, which hashes keys differently from the API's client. Per-user ordering holds only if every producer uses the same partitioner.

## Topic verification

Output of `kafka-topics.sh --describe` for each topic:

```text
Topic: user-events	TopicId: EX5V_rpQTSmDwbox7MQ9iw	PartitionCount: 6	ReplicationFactor: 3	Configs: min.insync.replicas=2
	Topic: user-events	Partition: 0	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2	Elr: 	LastKnownElr: 
	Topic: user-events	Partition: 1	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3	Elr: 	LastKnownElr: 
	Topic: user-events	Partition: 2	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1	Elr: 	LastKnownElr: 
	Topic: user-events	Partition: 3	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1	Elr: 	LastKnownElr: 
	Topic: user-events	Partition: 4	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2	Elr: 	LastKnownElr: 
	Topic: user-events	Partition: 5	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3	Elr: 	LastKnownElr: 
Topic: user-events.dlq	TopicId: _sqZB2H5RgChIjsJM3Yxmg	PartitionCount: 1	ReplicationFactor: 3	Configs: min.insync.replicas=2
	Topic: user-events.dlq	Partition: 0	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1	Elr: 	LastKnownElr: 
```

Kafka warns that names containing `.` and `_` can collide in metrics; avoid creating a `user-events_dlq`.

## Settings

### Topics

| Setting | Meaning |
|---|---|
| `user-events`, 6 partitions | Splits the topic so up to 6 consumers in one group can read in parallel, with ordering guaranteed only within a partition. |
| `user-events.dlq`, 1 partition | A dead-letter topic for events that can't be processed, where low volume makes one ordered partition enough. |
| Replication factor 3 | Every partition is stored on all three brokers, so the data survives the loss of a broker. |
| `min.insync.replicas=2` | With `acks=all`, a write succeeds only if at least 2 replicas are in sync, so one broker can be down without blocking writes (set on both topics). |

### Cluster

| Setting | Meaning |
|---|---|
| `image: apache/kafka:4.4.0` | Pins the official image so every run uses the same version. |
| `CLUSTER_ID` | The shared ID that makes the three nodes format their storage as one cluster. |
| `KAFKA_NODE_ID` | Gives each node a unique identity. |
| `KAFKA_PROCESS_ROLES=broker,controller` | Runs each node in combined mode. |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | Lists the three controllers that vote on cluster metadata. |
| `KAFKA_CONTROLLER_LISTENER_NAMES` | Names the listener used for controller traffic. |
| `KAFKA_LISTENERS` | Sets the ports each node binds: 19092 for containers, 9093 for controllers, 9092 for the host. |
| `KAFKA_ADVERTISED_LISTENERS` | Sets the addresses clients are told to connect to, which differ for containers and the host. |
| `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` | Maps every listener to unencrypted, unauthenticated `PLAINTEXT`. |
| `KAFKA_INTER_BROKER_LISTENER_NAME` | Makes brokers replicate over the container-network listener. |
| `KAFKA_LOG_DIRS` | Stores data in the path backed by each node's named volume. |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false` | Stops a mistyped topic name from silently creating a new topic. |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=3` | Replicates consumer group offsets across all brokers. |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=3` | Replicates transaction state across all brokers. |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=2` | Requires 2 in-sync replicas for transaction state writes. |
| `KAFKA_HEAP_OPTS` | Caps each JVM heap at 512 MB to fit a laptop. |

## Fault drill (2026-12-07)

One run on a single MacBook: 3 brokers, 2 consumer replicas and Postgres all in Docker, with about 11.2M rows already in `user_events`. Nothing was tuned.

**Input:** 600,000 replayed events built from MIND dev behaviors, sent at 2,000/s. The script drops events whose article isn't in the local database before sending (13,956 of the dev articles are missing), so these are not the full MIND dev set. 44,057 missing users were created first.

```bash
python -m scripts.replay_mind_events --news data/mind/dev/MINDsmall_dev/news.tsv \
  --behaviors data/mind/dev/MINDsmall_dev/behaviors.tsv --limit 600000 --run-id drill-1
```

| Time | Action |
|---|---|
| 60 s | `docker stop` of broker `kafka-2` |
| 120 s | `docker start` of `kafka-2` |
| 181 s | `docker kill` (SIGKILL, exit code 137) of consumer replica 1 |
| 210 s | `docker start` of replica 1 |
| 300 s | Replay ends |

### Results

| Measure | Result |
|---|---|
| Events acked | 600,000 of 600,000 |
| Producer delivery failures | 0 |
| Rows for `drill-1` | 600,000 (none lost, none duplicated) |
| New dead-lettered messages | 0 |
| **Duplicates skipped** | **0** |
| Max consumer lag, all partitions | 68,390 (at 245 s) |
| Max consumer lag, one partition | 20,329 |
| Lag back to 0 | 19.5 s after the replay ended (139 s after the kill) |
| Producer throughput | 2,000 acked/s |
| End-to-end throughput | about 1,880 rows/s (600,000 rows in 320 s) |

### What happened

- **Broker outage:** no delivery failures. Peak lag was about 6,500 after the stop and 6,600 after the restart, against 4,700 in the first minute, and fell back within about 10 s each time.
- **Produce latency was not measured.** Sent-minus-acked, logged every 5 s, showed no visible rise around the stop, but that is too coarse to show a short spike during leader election.
- **Consumer kill:** partitions 0-2 were not consumed for about 45 s. When replica 1 rejoined at 210 s, all 6 partitions stalled until about 226 s. Both are consistent with the group waiting for the dead member's session (45 s by default) to expire, though this was not confirmed in broker logs.
- **Idempotency was not exercised.** No message was redelivered into an already written row, so this run does not show duplicate skipping under a crash. That needs the kill to land between the database commit and the offset commit. The behavior is covered by `tests/test_event_consumer.py`.
- The killed replica's counters reset, so they were sampled about once a second. Sampled inserts total 599,500; the other 500 rows were counted after its last sample.

## Fault injection: crash after DB commit, before offset commit (2026-12-07)

A separate test from the drill above. **The crash timing was forced**: a test-only switch makes the consumer SIGKILL itself after the database commit and before the offset commit. It is off by default, and the crash variable is read only when test mode is on (`EVENTS_CONSUMER_TEST_MODE=1`).

**Pass criteria:** duplicates skipped equals the size of the redelivered batch, and the row count stays unchanged.

Procedure:

```bash
C="docker compose -f docker-compose.yml -f docker-compose.kafka.yml"   # bash; in zsh use ${=C}
$C stop events-consumer
python -m scripts.replay_mind_events --news data/mind/dev/MINDsmall_dev/news.tsv \
  --behaviors data/mind/dev/MINDsmall_dev/behaviors.tsv --limit 200 --run-id fault-1
# The shell keeps Python from being PID 1, which would ignore its own SIGKILL.
$C run --name fault-consumer --no-deps \
  -e EVENTS_CONSUMER_TEST_MODE=1 -e EVENTS_CONSUMER_CRASH_AFTER_DB_COMMIT=1 \
  events-consumer sh -c 'python -m pipelines.kafka.event_consumer; exit $?'
docker rm fault-consumer
$C start events-consumer   # 2 normal replicas
```

| Measure | After the crash | After redelivery |
|---|---|---|
| Rows for `fault-1` | 200 | 200 |
| Group committed offsets (sum) | 600,004 (unchanged) | 600,204 |
| Log end offsets (sum) | 600,204 | 600,204 |
| Duplicates skipped | | 200 (113 + 87 across the replicas) |
| Rows inserted by the replicas | | 0 |

The killed consumer logged a 200-message batch and exited with code 137. **Result: pass.**
