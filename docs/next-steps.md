# Next steps: ideas for learning more Kafka

Ideas for what to build next, each chosen to teach a part of Kafka the playground
doesn't cover yet. Written on 2026-12-19, after the fires, weather alerts and ISS
feeds were merged (PR #8).

## 1. Kafka Streams or windowed aggregation (done)

Done on 2026-12-20 with the Oneida County 911 incidents: `IncidentCountsTopology`
counts incidents per town per hour with Kafka Streams, served from its state store
at `/api/incident-counts`. See "Oneida County 911 incidents" in the README.

Count things over time windows: fires per region per hour, or earthquakes per
magnitude band per day, written to a new topic and served by the API.

- Teaches: stateful stream processing, tumbling and hopping windows, state stores,
  and how Kafka keeps that state on changelog topics so it survives a restart.
- Could use Kafka Streams directly, or Camel's aggregator with a Kafka-backed
  repository, for comparison.

## 2. Schema Registry and Avro (done)

Done on 2026-12-21: the earthquakes topic is Avro, with Confluent Schema Registry
in compose, and version 2 of the schema added `felt`. See "Avro and Schema
Registry" in the README.

Move one topic (earthquakes is a good fit) from JSON to Avro with a schema registry
added to compose.

- Teaches: typed messages, schema evolution (adding a field, removing one), and
  the compatibility modes (backward, forward, full) that decide which changes
  the registry accepts.
- Try changing the schema while old messages are still on the topic.

## 3. Exactly-once processing

Use a transactional producer so that reading from one topic, processing and
writing to another commits as one step: either all of it happens or none of it.

- Teaches: idempotent producers, transactions, `isolation.level=read_committed`,
  and how this differs from the at-least-once with manual commits the persist
  routes use now.

## 4. A second consumer group on an existing topic (done)

Done on 2026-12-20: `IncidentAlertRoute` reads the `incidents` topic in a group of
its own, beside `PersistIncidentRoute`, and raises alerts for serious incidents.

Add an independent reader of a topic that's already consumed: for example, an
alerting route on `earthquakes` that logs or notifies on magnitude 6+, next to
the persist route.

- Teaches: each consumer group keeps its own offsets, so a new group can start
  from the beginning and replay history without affecting the others. This is
  the clearest difference from a RabbitMQ queue, where a message is gone once
  it is consumed.
- Watch both groups' offsets and lag in Kafka UI.

## 5. A multi-broker cluster in compose

Run three Kafka brokers with replication factor 3 (`KAFKA_TOPICS_REPLICATIONFACTOR`),
then stop one and watch what happens.

- Teaches: replicas, partition leaders, in-sync replicas (ISR), `min.insync.replicas`
  with `acks=all`, and leader election when a broker goes down.
- Kafka UI shows each partition's leader and replicas as brokers come and go.

## On hold

- Switching from Kafka to RabbitMQ: set aside for now, since RabbitMQ is the
  familiar one and the goal is to learn Kafka.
