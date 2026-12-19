# CamelPlayground

A learning playground for [Apache Camel](https://camel.apache.org/) on Spring Boot.

## Stack

- Java 21
- Spring Boot 4.2
- Camel Spring Boot 4.24
- Jsoup for HTML parsing, camel-sql + Postgres for storage
- Maven, GitHub Actions, Testcontainers

## Build and run

```bash
mvn test              # unit tests only (no Docker needed)
mvn verify            # unit tests + integration tests (needs Docker for Testcontainers)

# start a local Postgres, then the app
docker run -d --name camel-pg -p 5432:5432 \
  -e POSTGRES_DB=camelplayground -e POSTGRES_USER=camel -e POSTGRES_PASSWORD=camel \
  postgres:17-alpine
mvn spring-boot:run   # logs a heartbeat every 5 s and scrapes quotes every 60 s
```

Peek at what was saved with `docker exec -it camel-pg psql -U camel camelplayground -c 'select author, tags from quotes'`.

Scraper settings live under `scraper.*` in `application.yml` (`url`, `period`, `delay`, `enabled`).

Change the heartbeat interval with `--heartbeat.period=<millis>` or in `src/main/resources/application.yml`.

## Layout

- `routes/HeartbeatRoute` – a timer route that logs a heartbeat.
- `HeartbeatRouteTest` – swaps the timer for `direct:tick` with AdviceWith and checks the log endpoint via a mock.
- `HeartbeatTimerTest` – lets the real timer run at a fast period to check end-to-end wiring.
- `routes/ScrapeQuotesRoute` – fetch and parse: timer → HTTP GET of quotes.toscrape.com → `QuoteParser` (Jsoup) → split → `direct:persistQuote`.
- `routes/PersistQuoteRoute` – save: inserts one `Quote` into the `quotes` table with camel-sql, skipping duplicates. The `direct:persistQuote` hand-off is the seam where a broker such as Kafka can go later.
- `quotes/Quote`, `quotes/QuoteParser` – the POJO and the Jsoup parsing; `schema.sql` creates the table on startup.
- `QuoteParserTest` – plain JUnit test of the parser against a saved page in `src/test/resources/fixtures`.
- `ScrapeQuotesRouteTest`, `PersistQuoteRouteTest` – AdviceWith + mock endpoint tests of each route on its own. Unit tests use in-memory H2 (see `src/test/resources/config/application.yml`) and never call the real site.
- `QuotesPersistenceIT` – Testcontainers starts a real Postgres; runs the whole scrape → save flow twice and checks rows are saved once each.
