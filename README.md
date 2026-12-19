# CamelPlayground

A learning playground for [Apache Camel](https://camel.apache.org/) on Spring Boot.

## Stack

- Java 25
- Spring Boot 4.2
- Camel Spring Boot 4.24
- Jsoup for HTML parsing, camel-sql + Postgres for storage
- Kafka (camel-kafka, JSON via camel-jackson3) between scraping and saving
- REST DSL on platform-http (Spring MVC's embedded server) for the API
- Spring Boot Actuator, camel-micrometer and Prometheus for health and metrics
- Docker multi-stage build, docker-compose
- Maven, GitHub Actions, Testcontainers

## How data flows

```
timer -> HTTP GET -> Jsoup parse -> split -> skip if seen -> JSON -> Kafka "quotes"  (ScrapeQuotesRoute)
Kafka "quotes" -> JSON -> Quote -> normalize -> INSERT into Postgres                 (PersistQuoteRoute)
                    \--- can never be saved ---> Kafka "quotes.dlq"                    (DeadLetterRoute)
GET /api/quotes -> SELECT from Postgres -> JSON                                      (QuotesRestRoute)
```

The two routes only share the topic, so either side can be stopped, restarted or scaled on its own.

### Publishing each quote once (idempotent consumer)

The scrape route runs each quote through Camel's [idempotent consumer](https://camel.apache.org/components/latest/eips/idempotentConsumer-eip.html), keyed by a SHA-256 of its author and text. The keys live in Postgres (`CAMEL_MESSAGEPROCESSED`, via `JdbcMessageIdRepository`), so scraping an unchanged page publishes nothing, even after a restart. If publishing a quote fails, its key is removed and it is tried again next scrape. The `quotes` table's unique constraint stays as a second guard, because Kafka can deliver a message twice.

### When saving fails (dead-letter channel)

Offsets are committed only once a quote is saved or dead-lettered, so no message is ever skipped. What happens to a failure depends on whether trying again could help:

| Failure | Retries | Then |
|---|---|---|
| Not JSON, or no text or author | none | to `quotes.dlq` |
| Database unavailable (connection, transient or recoverable errors) | 3, backing off 1 s, 2 s, 4 s | Kafka delivers it again; never dead-lettered |
| Anything else, e.g. a value too long for its column | 2 | to `quotes.dlq` |

A dead letter is the original message, unchanged and with the same key. It carries a `dlqError` header (exception and message) and a `dlqSource` header (`topic-partition@offset`). These are plain `onException` clauses rather than Camel's `deadLetterChannel` error handler, because that handler would dead-letter everything, outages included.

## REST API

| Request | Returns |
|---|---|
| `GET /api/quotes` | Saved quotes, newest first. Optional `tag` (a whole tag, case ignored), `author` (case ignored) and `limit` (1–100, default 20) |
| `GET /api/quotes/{id}` | One quote, or 404 |

```json
{"id": 10, "text": "A day without sunshine is like, you know, night.", "author": "Steve Martin",
 "tags": ["humor", "obvious", "simile"], "scrapedAt": "2026-12-19T03:57:12.428643"}
```

Bad parameters get a 400. Errors come back as JSON too: `{"error": "..."}`.

## Health and metrics

| Endpoint | Shows |
|---|---|
| `/actuator/health` | Overall status, plus Postgres, disk and each Camel check (context, every route and consumer, including the Kafka consumer) |
| `/actuator/prometheus` | Every metric, in Prometheus format |
| `/actuator/metrics/<name>` | One metric, as JSON |
| `/actuator/camelroutes` | Camel's routes and their state |

As well as Camel's own route metrics (`camel_exchanges_total{routeId=...}`, route timers and so on), the routes count:

- `quotes.published`: new quotes sent to Kafka
- `quotes.duplicates`: quotes skipped as already published
- `quotes.saved`: rows inserted
- `quotes.dead.lettered`: messages sent to `quotes.dlq`

## Build and run

```bash
./mvnw test            # unit tests only (no Docker needed)
./mvnw verify          # unit tests + integration tests (needs Docker for Testcontainers)
```

`./mvnw` (`mvnw.cmd` on Windows) is the Maven Wrapper: it downloads the Maven version pinned in `.mvn/wrapper/maven-wrapper.properties` on first use, so no local Maven install is needed.

### Everything in Docker

```bash
docker compose up --build   # Postgres, Kafka and the app; scrapes every 60 s
docker compose down -v      # stop and delete the data volume
```

### App on your machine, Postgres and Kafka in Docker

```bash
docker compose up -d postgres kafka
./mvnw spring-boot:run # logs a heartbeat every 5 s and scrapes quotes every 60 s
```

Kafka is on `localhost:9092`, Postgres on `localhost:5432` and the app (API and actuator) on `localhost:8080` either way.

### Poking at it

```bash
# What was saved
docker compose exec postgres psql -U camel camelplayground -c 'select author, tags from quotes'
# Watch messages on the topic
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic quotes --from-beginning --property print.key=true
# Publish a quote by hand; the persist route saves it
echo '{"text":"Hello.","author":"Me","tags":["Demo"]}' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic quotes
# ...or a bad one, then see it on the dead-letter topic with its headers
echo 'not a quote' | docker compose exec -T kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic quotes
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic quotes.dlq --from-beginning --formatter-property print.headers=true
# The API, health and metrics
curl 'localhost:8080/api/quotes?tag=humor&limit=5'
curl localhost:8080/actuator/health
curl -s localhost:8080/actuator/prometheus | grep ^quotes_
```

Scraper settings live under `scraper.*` in `application.yml` (`url`, `period`, `delay`, `enabled`). Kafka settings are under `quotes.*` (`topic`, `publish-uri`, `consume-uri`, `dlq-uri`, `retry.delay`) and `camel.component.kafka.brokers`, and actuator settings under `management.*`.

Change the heartbeat interval with `--heartbeat.period=<millis>` or in `src/main/resources/application.yml`.

## Layout

- `routes/HeartbeatRoute` – a timer route that logs a heartbeat.
- `HeartbeatRouteTest` – swaps the timer for `direct:tick` with AdviceWith and checks the log endpoint via a mock.
- `HeartbeatTimerTest` – lets the real timer run at a fast period to check end-to-end wiring.
- `routes/ScrapeQuotesRoute` – producer: timer → HTTP GET of quotes.toscrape.com → `QuoteParser` (Jsoup) → split → JSON → Kafka, keyed by author.
- `routes/ScrapeQuotesRoute` also runs the idempotent consumer, backed by the `publishedQuotes` repository from `quotes/QuotesConfiguration`.
- `routes/PersistQuoteRoute` – consumer: Kafka → JSON back to `Quote` → `QuoteNormalizer` → insert into the `quotes` table with camel-sql, skipping duplicates; its `onException` clauses decide between retrying and dead-lettering.
- `routes/DeadLetterRoute` – publishes a message that can never be saved to `quotes.dlq` with `dlqError`/`dlqSource` headers, then commits its offset.
- `routes/QuotesRestRoute` – REST DSL declarations, plus the `direct:` routes behind them that run the camel-sql queries; `quotes/StoredQuote` is a saved row as JSON.
- `quotes/Quote`, `quotes/QuoteParser`, `quotes/QuoteNormalizer`, `quotes/InvalidQuoteException` – the POJO (with its fingerprint), the Jsoup parsing and the tidy-up and validation step; `schema.sql` creates the tables on startup.
- `Dockerfile` – multi-stage: Maven builds the jar, then only the JRE and the layered jar go into the runtime image (runs as a non-root user).
- `docker-compose.yml` – Postgres, single-node Kafka (KRaft, no ZooKeeper) and the app, with health checks so the app waits for both.
- `QuoteParserTest`, `QuoteNormalizerTest` – plain JUnit tests; the parser runs against a saved page in `src/test/resources/fixtures`.
- `ScrapeQuotesRouteTest`, `PersistQuoteRouteTest` – AdviceWith + mock endpoint tests of each route on its own: dedupe across scrapes, and each kind of failure (dead-lettered, retried, or handed back to Kafka). Unit tests swap Kafka for `direct:quotes`, the DLQ for `mock:dead-letter` and Postgres for in-memory H2 (see `src/test/resources/config/application.yml`), and never call the real site. H2 has no `INSERT ... ON CONFLICT`, so real inserts are only tested in the ITs.
- `QuotesRestRouteTest`, `ObservabilityTest` – start the embedded server on a random port and call the API and actuator endpoints over HTTP.
- `QuotesStreamingIT` – Testcontainers starts a real Kafka and Postgres; runs the whole scrape → Kafka → save flow twice, waits for the consumer with a `NotifyBuilder`, checks each quote is published and saved once, then checks the counters and calls the REST API against Postgres.
- `QuotesRedeliveryIT` – on real Kafka and Postgres: a simulated database outage is retried until the quote is saved, while a non-JSON message and a quote Postgres rejects end up on the DLQ topic, without blocking the messages behind them.

## CI

GitHub Actions runs `./mvnw verify` (unit + integration tests), then a second job checks `docker-compose.yml` and builds the Docker image with a layer cache. The image is not pushed anywhere yet.
