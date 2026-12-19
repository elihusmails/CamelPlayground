# CamelPlayground

A learning playground for [Apache Camel](https://camel.apache.org/) on Spring Boot.

## Stack

- Java 21
- Spring Boot 4.2
- Camel Spring Boot 4.24
- Jsoup for HTML parsing, camel-sql + Postgres for storage
- Kafka (camel-kafka, JSON via camel-jackson3) between scraping and saving
- Docker multi-stage build, docker-compose
- Maven, GitHub Actions, Testcontainers

## How data flows

```
timer -> HTTP GET -> Jsoup parse -> split -> JSON -> Kafka topic "quotes"     (ScrapeQuotesRoute)
Kafka topic "quotes" -> JSON -> Quote -> normalize -> INSERT into Postgres  (PersistQuoteRoute)
```

The two routes only share the topic, so either side can be stopped, restarted or scaled on its own.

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

Kafka is on `localhost:9092` and Postgres on `localhost:5432` either way.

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
```

Scraper settings live under `scraper.*` in `application.yml` (`url`, `period`, `delay`, `enabled`), Kafka settings under `quotes.*` and `camel.component.kafka.brokers`.

Change the heartbeat interval with `--heartbeat.period=<millis>` or in `src/main/resources/application.yml`.

## Layout

- `routes/HeartbeatRoute` – a timer route that logs a heartbeat.
- `HeartbeatRouteTest` – swaps the timer for `direct:tick` with AdviceWith and checks the log endpoint via a mock.
- `HeartbeatTimerTest` – lets the real timer run at a fast period to check end-to-end wiring.
- `routes/ScrapeQuotesRoute` – producer: timer → HTTP GET of quotes.toscrape.com → `QuoteParser` (Jsoup) → split → JSON → Kafka, keyed by author.
- `routes/PersistQuoteRoute` – consumer: Kafka → JSON back to `Quote` → `QuoteNormalizer` → insert into the `quotes` table with camel-sql, skipping duplicates.
- `quotes/Quote`, `quotes/QuoteParser`, `quotes/QuoteNormalizer` – the POJO, the Jsoup parsing and the tidy-up step; `schema.sql` creates the table on startup.
- `Dockerfile` – multi-stage: Maven builds the jar, then only the JRE and the layered jar go into the runtime image (runs as a non-root user).
- `docker-compose.yml` – Postgres, single-node Kafka (KRaft, no ZooKeeper) and the app, with health checks so the app waits for both.
- `QuoteParserTest`, `QuoteNormalizerTest` – plain JUnit tests; the parser runs against a saved page in `src/test/resources/fixtures`.
- `ScrapeQuotesRouteTest`, `PersistQuoteRouteTest` – AdviceWith + mock endpoint tests of each route on its own. Unit tests swap Kafka for `direct:quotes` and Postgres for in-memory H2 (see `src/test/resources/config/application.yml`), and never call the real site.
- `QuotesStreamingIT` – Testcontainers starts a real Kafka and Postgres; runs the whole scrape → Kafka → save flow twice, waits for the consumer with a `NotifyBuilder`, and checks rows are saved once each.

## CI

GitHub Actions runs `./mvnw verify` (unit + integration tests), then a second job checks `docker-compose.yml` and builds the Docker image with a layer cache. The image is not pushed anywhere yet.
