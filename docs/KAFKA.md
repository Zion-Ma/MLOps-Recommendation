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
- Nothing consumes the topic yet, so in `kafka` mode events do not reach Postgres.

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
