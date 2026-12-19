# CamelPlayground

A learning playground for [Apache Camel](https://camel.apache.org/) on Spring Boot. Two pipelines run side by side, each with Kafka between fetching and saving: quotes scraped from https://quotes.toscrape.com/, and earthquakes from the [USGS feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php), which are also served to Google Earth as a live KML layer.

## Stack

- Java 25
- Spring Boot 4.2
- Camel Spring Boot 4.24
- Jsoup for HTML parsing, Jackson for the USGS GeoJSON, camel-sql + Postgres for storage
- Kafka (camel-kafka, JSON via camel-jackson3) between scraping and saving
- REST DSL on platform-http (Spring MVC's embedded server) for the API, camel-freemarker for its KML
- camel-openapi-java and Swagger UI for the API's documentation
- Spring Boot Actuator, camel-micrometer, Prometheus and Grafana for health and metrics
- Docker multi-stage build, docker-compose
- Maven, GitHub Actions, Testcontainers

## How data flows

```
timer -> loop over pages: HTTP GET -> Jsoup parse -> split -> skip if seen -> JSON -> Kafka "quotes"
         (next page from the Next link, until the last page)                 (ScrapeQuotesRoute)
Kafka "quotes" -> JSON -> Quote -> normalize -> INSERT into Postgres                 (PersistQuoteRoute)
                    \--- can never be saved ---> Kafka "quotes.dlq"                    (DeadLetterRoute)
GET /api/quotes -> SELECT from Postgres -> JSON                                      (QuotesRestRoute)

timer -> HTTP GET USGS feed -> parse GeoJSON -> split -> skip if this revision was seen -> JSON
      -> Kafka "earthquakes"                                                     (EarthquakeFeedRoute)
Kafka "earthquakes" -> JSON -> Earthquake -> validate -> MERGE into Postgres     (PersistEarthquakeRoute)
                         \--- can never be saved ---> Kafka "earthquakes.dlq"     (DeadLetterRoute)
GET /api/earthquakes(.kml) -> SELECT within a bounding box -> JSON, or KML       (EarthquakesRestRoute)
```

In each pipeline the two routes only share the topic, so either side can be stopped, restarted or scaled on its own.

### Every page (loop)

Each run starts at `scraper.url` and follows the pager's Next link (`QuoteParser.nextPage`) in a `loopDoWhile`, so it collects all 10 pages (100 quotes), not just the first. The current URL and the number of pages fetched are exchange variables, kept beside the message rather than in it. Before each request the route clears the headers and the body and sets `GET`: camel-http POSTs any body it is given, and by page 2 the body holds page 1's quotes. A run stops after `scraper.max-pages` pages (default 20) in case the site ever links in a circle, and waits `scraper.page-delay` ms (default 250) between pages.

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

### Earthquakes

Every minute (`earthquakes.period`) the feed route fetches USGS's [past-day feed of all earthquakes](https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson), about 200 events, which USGS itself refreshes every minute. It splits the feed into one `Earthquake` per event and publishes it to Kafka, keyed by the USGS event id.

The feed lists every event again on each fetch, and USGS revises events after the fact: a first automatic magnitude is replaced by a reviewed one, a location is refined. So the idempotent consumer is keyed by the event id *and* its `updated` time. An unchanged event is skipped, and a revised one is published again.

The persist route saves with a `MERGE` (it works on both Postgres and H2): a new event is inserted, and a revision replaces the saved row only if it is newer. A revision that arrives late, after a newer one, changes nothing. Kafka can deliver a message twice, so this matters.

Failures are handled as for quotes, with `earthquakes.dlq` as the dead-letter topic: messages that are not JSON, or have no id, no times or an impossible position, are dead-lettered at once. Both persist routes get these rules from `AtLeastOnceRouteBuilder`.

### Google Earth

The app serves the saved earthquakes as KML, which Google Earth reads:

- `/api/earthquakes.kml` is the earthquakes themselves. Each has a placemark at its epicentre, sized and colored by magnitude, with the place, time, depth and a link to the USGS event page. The placemarks sit in one folder per magnitude band, so the Places panel works as the legend and a band can be switched off. Each placemark has a time, so Google Earth's time slider can play the day back.
- `/api/earthquakes/network-link.kml` is a small file that tells Google Earth to keep loading the first one. It reloads every 60 seconds, and again a second after you stop moving the map, asking only for what is in view (Google Earth adds `bbox=west,south,east,north`).

To use it, install [Google Earth Pro](https://www.google.com/earth/about/versions/) (the desktop app; the web version cannot load network links from `localhost`), start the app, then either:

- open http://localhost:8080/api/earthquakes/network-link.kml in a browser and open the downloaded file with Google Earth Pro, or
- in Google Earth Pro, choose **Add > Network Link** and paste the same URL.

"USGS earthquakes (CamelPlayground)" appears under Temporary Places. To keep it, drag it into My Places. The link's filters can be set on the URL, and they carry over to every reload: for example `network-link.kml?minMagnitude=2.5&hours=12`. The network link points back at the host and port it was fetched from, so if you put the app behind a proxy, open the link through the proxy as well.

## REST API

| Request | Returns |
|---|---|
| `GET /api/quotes` | Saved quotes, newest first. Optional `tag` (a whole tag, case ignored), `author` (case ignored) and `limit` (1–100, default 20) |
| `GET /api/quotes/{id}` | One quote, or 404 |
| `GET /api/earthquakes` | Saved earthquakes, newest first. Optional `bbox` (`west,south,east,north` in degrees; west greater than east crosses the antimeridian), `minMagnitude`, `hours` (1–720, default 24) and `limit` (1–5000, default 500) |
| `GET /api/earthquakes.kml` | The same, with the same parameters, as KML for Google Earth |
| `GET /api/earthquakes/network-link.kml` | A Google Earth network link to the KML (see [Google Earth](#google-earth)); takes `minMagnitude`, `hours` and `limit` |

```json
{"id": 10, "text": "A day without sunshine is like, you know, night.", "author": "Steve Martin",
 "tags": ["humor", "obvious", "simile"], "scrapedAt": "2026-12-19T03:57:12.428643"}
```

```json
{"id": "us7000u78j", "magnitude": 5.7, "magnitudeType": "mww", "place": "252 km SE of Masohi, Indonesia",
 "time": "2026-12-19T06:03:01.622Z", "updated": "2026-12-19T08:11:41.802Z", "longitude": 130.4188,
 "latitude": -5.059, "depthKm": 10.0, "status": "reviewed", "type": "earthquake",
 "url": "https://earthquake.usgs.gov/earthquakes/eventpage/us7000u78j", "alert": "green", "tsunami": false}
```

Bad parameters get a 400. Errors come back as JSON too (`{"error": "..."}`), and as plain text from the KML endpoints.

The same REST DSL declarations describe the API: camel-openapi-java serves an OpenAPI 3 document at `/api/openapi.json`, and **http://localhost:8080/api-docs.html** shows it in Swagger UI (from the `swagger-ui` webjar), where you can try each request.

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
- `quotes.pages.scraped`: pages fetched
- `earthquakes.published`: new or revised events sent to Kafka
- `earthquakes.duplicates`: events skipped because the feed showed them again unchanged
- `earthquakes.saved`: rows inserted or replaced by a newer revision
- `earthquakes.dead.lettered`: messages sent to `earthquakes.dlq`

All of them are registered at 0 when the app starts, so Prometheus sees each one before it first goes up.

### Grafana

`docker compose up` also starts Prometheus (**http://localhost:9090**), which scrapes `/actuator/prometheus` every 15 s, and Grafana (**http://localhost:3000**, no login needed to look; `admin`/`admin` to edit). Grafana opens on the CamelPlayground dashboard:

- **Quotes**: tiles for quotes saved, published, skipped as duplicates, pages scraped and dead-lettered over the time range (dead letters turn red), then the quote flow and dead letters per minute
- **Earthquakes**: the same for the earthquakes pipeline: saved, published (new or revised), unchanged and dead-lettered, then the flow per minute
- **Camel routes**: exchanges, failed exchanges and mean time per exchange, for each route, in one row for quotes (with the heartbeat) and one for earthquakes
- **API and JVM**: API requests by endpoint and status, and heap in use

The data source and dashboard are provisioned from `monitoring/grafana/`. Edits made in Grafana last until it restarts; to keep one, export the dashboard's JSON over `monitoring/grafana/dashboards/camel-playground.json`. In compose, the app waits 20 s before its first scrape and its first fetch of the earthquake feed (`SCRAPER_DELAY`, `EARTHQUAKES_DELAY`), so that Prometheus has seen the counters at 0 first.

## Prerequisites

- **JDK 25** to build and test. The Maven Wrapper downloads Maven, but not a JDK.
- **Docker** for the integration tests (Testcontainers), for `docker compose`, and to build the image.
- Internet access for the app itself, which scrapes https://quotes.toscrape.com/ and fetches the USGS feed. The tests call neither.
- **Google Earth Pro**, to see the earthquakes on the globe (optional).

## Build and test

```bash
./mvnw test                          # unit tests only (no Docker needed)
./mvnw verify                        # unit tests + integration tests (needs Docker for Testcontainers)
./mvnw test -Dtest=QuotesRestRouteTest                                        # one unit test class
./mvnw verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=QuotesStreamingIT   # one IT
./mvnw package -DskipTests           # just the jar: target/camel-playground-0.0.1-SNAPSHOT.jar
docker build -t camel-playground .   # just the image (builds the jar inside; needs no local JDK)
```

`./mvnw` (`mvnw.cmd` on Windows) is the Maven Wrapper: it downloads the Maven version pinned in `.mvn/wrapper/maven-wrapper.properties` on first use, so no local Maven install is needed. A full `verify` takes about two minutes, most of it starting containers.

## Run it locally

### Everything in Docker

```bash
docker compose up --build   # Postgres, Kafka, the app, Prometheus and Grafana; scrapes and fetches every 60 s
docker compose down         # stop and remove the containers (Kafka's topics go with them)
docker compose down -v      # ...and delete the Postgres volume: saved quotes, earthquakes and the idempotent repositories
```

| Service | From your machine |
|---|---|
| REST API, Swagger UI, actuator | http://localhost:8080 (`/api/quotes`, `/api/earthquakes`, `/api-docs.html`, `/actuator/health`) |
| Google Earth network link | http://localhost:8080/api/earthquakes/network-link.kml |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Postgres | `localhost:5432`, database `camelplayground`, user and password `camel` |
| Kafka | `localhost:9092` (other containers use `kafka:29092`) |

### App on your machine, Postgres and Kafka in Docker

```bash
docker compose up -d postgres kafka
./mvnw spring-boot:run   # or: java -jar target/camel-playground-0.0.1-SNAPSHOT.jar
```

The defaults in `application.yml` already point at `localhost:5432` and `localhost:9092`, so nothing needs setting. Prometheus and Grafana run only in the first setup, as they scrape the app at `app:8080` inside compose.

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
curl -s localhost:8080/actuator/prometheus | grep -E '^(quotes|earthquakes)_'
# Earthquakes of magnitude 4.5 and over in the past week, around Japan, then as KML
curl 'localhost:8080/api/earthquakes?bbox=125,25,150,48&minMagnitude=4.5&hours=168'
curl 'localhost:8080/api/earthquakes.kml?minMagnitude=4.5'
docker compose exec postgres psql -U camel camelplayground \
  -c 'select magnitude, place, occurred_at from earthquakes order by magnitude desc nulls last limit 10'
```

## Configuration

Settings live in `src/main/resources/application.yml`. Any of them can be overridden without rebuilding, either as an environment variable or as a `--name=value` argument (for example `--scraper.period=10000`). An environment variable is the setting's name in upper case with `.` turned into `_`. Dashes differ: for this app's own settings (`scraper.*`, `quotes.*`, `earthquakes.*`, `heartbeat.*`) a `-` also becomes `_` (`scraper.max-pages` is `SCRAPER_MAX_PAGES`). For Spring's and Camel's settings the dash is dropped (`camel.health.exposure-level` is `CAMEL_HEALTH_EXPOSURELEVEL`). The table gives each name.

| Setting | Environment variable | Default | What it does |
|---|---|---|---|
| `spring.datasource.url` | `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/camelplayground` | The Postgres database. `schema.sql` creates its tables on startup |
| `spring.datasource.username` / `.password` | `SPRING_DATASOURCE_USERNAME` / `_PASSWORD` | `camel` / `camel` | Its login |
| `camel.component.kafka.brokers` | `CAMEL_COMPONENT_KAFKA_BROKERS` | `localhost:9092` | The Kafka bootstrap servers |
| `server.port` | `SERVER_PORT` | `8080` | Port for the API, Swagger UI and actuator |
| `scraper.url` | `SCRAPER_URL` | `https://quotes.toscrape.com/` | First page of each run |
| `scraper.period` | `SCRAPER_PERIOD` | `60000` | Milliseconds between runs |
| `scraper.delay` | `SCRAPER_DELAY` | `1000` | Milliseconds before the first run (compose sets 20000) |
| `scraper.max-pages` | `SCRAPER_MAX_PAGES` | `20` | Most pages one run follows |
| `scraper.page-delay` | `SCRAPER_PAGE_DELAY` | `250` | Milliseconds between pages |
| `scraper.enabled` | `SCRAPER_ENABLED` | `true` | `false` stops the scrape route starting (the consumer and API still run) |
| `quotes.topic` | `QUOTES_TOPIC` | `quotes` | The Kafka topic between the two routes; the dead-letter topic is this plus `.dlq` |
| `quotes.publish-uri`, `quotes.consume-uri`, `quotes.dlq-uri` | `QUOTES_PUBLISH_URI`, ... | Kafka URIs built from `quotes.topic` | Where the routes publish, consume and dead-letter. The consumer's URI holds the group id and the commit settings that make delivery at-least-once; see the comments in `application.yml` before changing it |
| `quotes.retry.delay` | `QUOTES_RETRY_DELAY` | `1000` | First wait before retrying a failed save; doubles while the database is unavailable |
| `earthquakes.feed-url` | `EARTHQUAKES_FEED_URL` | USGS's past-day feed of all earthquakes | Any USGS GeoJSON summary feed, for example `.../summary/4.5_week.geojson` for magnitude 4.5 and over in the past week |
| `earthquakes.period` | `EARTHQUAKES_PERIOD` | `60000` | Milliseconds between fetches. USGS refreshes the feed every minute, so shorter gains nothing |
| `earthquakes.delay` | `EARTHQUAKES_DELAY` | `5000` | Milliseconds before the first fetch (compose sets 20000) |
| `earthquakes.enabled` | `EARTHQUAKES_ENABLED` | `true` | `false` stops the feed route starting (the consumer and API still run) |
| `earthquakes.topic` | `EARTHQUAKES_TOPIC` | `earthquakes` | The Kafka topic between the two routes; the dead-letter topic is this plus `.dlq` |
| `earthquakes.publish-uri`, `earthquakes.consume-uri`, `earthquakes.dlq-uri` | `EARTHQUAKES_PUBLISH_URI`, ... | Kafka URIs built from `earthquakes.topic` | As for quotes, with a consumer group of its own |
| `earthquakes.retry.delay` | `EARTHQUAKES_RETRY_DELAY` | `1000` | As `quotes.retry.delay` |
| `heartbeat.period` | `HEARTBEAT_PERIOD` | `5000` | Milliseconds between heartbeat log lines |
| `management.endpoints.web.exposure.include` | `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE` | `health,info,metrics,prometheus,camelroutes` | Which actuator endpoints are served |
| `camel.health.exposure-level` | `CAMEL_HEALTH_EXPOSURELEVEL` | `full` | How much of each Camel health check `/actuator/health` shows |

The unit tests override some of these (H2 instead of Postgres, `direct:` instead of Kafka, the scraper and feed off) in `src/test/resources/config/application.yml`.

## Deploying

So far the app only runs on your machine with `docker compose`. CI builds the image on every push but does not push it to a registry, and there are no deployment manifests. To run it somewhere else:

- **Image:** build it with `docker build -t camel-playground .`, or push the one CI builds by adding a registry login and `push: true` to the `docker` job in `.github/workflows/ci.yml`. The image runs as a non-root user, listens on 8080 and sizes its heap from the container's memory limit (`-XX:MaxRAMPercentage=75`).
- **Needs:** Postgres (any recent version: the tables are created on startup) and Kafka. Topics are created on first use if the broker allows it (`auto.create.topics.enable`); otherwise create `quotes`, `quotes.dlq`, `earthquakes` and `earthquakes.dlq` first. Outbound HTTPS to quotes.toscrape.com and earthquake.usgs.gov.
- **Set:** `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` and `CAMEL_COMPONENT_KAFKA_BROKERS`, at least.
- **Health checks:** `/actuator/health/liveness` and `/actuator/health/readiness` for an orchestrator's probes; `/actuator/health` for the full picture.
- **More than one instance:** every instance consumes from the same Kafka group, so they share the topic's partitions (3 in compose) and each quote is saved once. Every instance also scrapes the whole site. The shared idempotent repository still publishes each quote once (if two instances race on a quote, one adds its key and the other sees a duplicate), but to fetch the site only once, set `SCRAPER_ENABLED=false` on all but one. The same goes for the earthquake feed and `EARTHQUAKES_ENABLED`.
- **Before it leaves your machine:** the passwords in `application.yml` and `docker-compose.yml` (Postgres `camel`/`camel`, Grafana `admin`/`admin`) are local defaults; replace them with secrets. The API and actuator have no authentication, and `/actuator/health` shows details of every check, so keep them off the public internet or put them behind a gateway.

## Layout

- `routes/HeartbeatRoute` – a timer route that logs a heartbeat.
- `HeartbeatRouteTest` – swaps the timer for `direct:tick` with AdviceWith and checks the log endpoint via a mock.
- `HeartbeatTimerTest` – lets the real timer run at a fast period to check end-to-end wiring.
- `routes/ScrapeQuotesRoute` – producer: timer → a loop over quotes.toscrape.com's pages (HTTP GET → `QuoteParser` (Jsoup) → split → JSON → Kafka, keyed by author).
- `routes/ScrapeQuotesRoute` also runs the idempotent consumer, backed by the `publishedQuotes` repository from `quotes/QuotesConfiguration`.
- `routes/PersistQuoteRoute` – consumer: Kafka → JSON back to `Quote` → `QuoteNormalizer` → insert into the `quotes` table with camel-sql, skipping duplicates; its `onException` clauses decide between retrying and dead-lettering.
- `routes/AtLeastOnceRouteBuilder` – the error rules both persist routes share: dead-letter bad input at once, wait out a database outage, retry anything else twice.
- `routes/DeadLetterRoute` – publishes a message that can never be saved to its dead-letter topic with `dlqError`/`dlqSource` headers, then commits its offset. `routes/DeadLetterRoutes` makes one for each pipeline.
- `routes/EarthquakeFeedRoute` – producer: timer → HTTP GET of the USGS feed → `EarthquakeFeedParser` → split → idempotent consumer keyed by id and revision → JSON → Kafka, keyed by event id.
- `routes/PersistEarthquakeRoute` – consumer: Kafka → `Earthquake` → `EarthquakeValidator` → `MERGE` into the `earthquakes` table, keeping the newest revision.
- `routes/EarthquakesRestRoute` – the earthquakes API: JSON, KML (`templates/earthquakes.kml.ftlx`, from the model `earthquakes/KmlDocument` builds) and the network link (`templates/network-link.kml.ftlx`); `earthquakes/EarthquakeQuery` parses and checks the parameters.
- `earthquakes/` – also `Earthquake` (the record, with its revision key and SQL parameters), `EarthquakesConfiguration` (the `publishedEarthquakes` repository and the counters) and `InvalidEarthquakeException`.
- `routes/QuotesRestRoute` – REST DSL declarations, plus the `direct:` routes behind them that run the camel-sql queries; `quotes/StoredQuote` is a saved row as JSON.
- `quotes/Quote`, `quotes/QuoteParser`, `quotes/QuoteNormalizer`, `quotes/InvalidQuoteException` – the POJO (with its fingerprint), the Jsoup parsing and the tidy-up and validation step; `schema.sql` creates the tables on startup.
- `Dockerfile` – multi-stage: Maven builds the jar, then only the JRE and the layered jar go into the runtime image (runs as a non-root user).
- `docker-compose.yml` – Postgres, single-node Kafka (KRaft, no ZooKeeper), the app, Prometheus and Grafana, with health checks so the app waits for Postgres and Kafka.
- `QuoteParserTest`, `QuoteNormalizerTest` – plain JUnit tests; the parser runs against a saved page in `src/test/resources/fixtures`.
- `EarthquakeFeedParserTest`, `EarthquakeValidatorTest`, `EarthquakeQueryTest` – plain JUnit tests; the parser reads three real events saved from the USGS feed.
- `EarthquakeFeedRouteTest`, `PersistEarthquakeRouteTest` – the earthquake routes on their own: an unchanged event skipped, a revision published again, the `MERGE` (on H2) keeping the newest revision, and bad messages dead-lettered.
- `EarthquakesRestRouteTest` – the earthquakes API over HTTP: bounding boxes (including across the antimeridian), the KML parsed back as XML, and the network link, followed to the KML it points at.
- `ScrapeQuotesRouteTest`, `PersistQuoteRouteTest` – AdviceWith + mock endpoint tests of each route on its own: paging through a saved two-page site (`Fixtures.pageAt`), dedupe across scrapes, and each kind of failure (dead-lettered, retried, or handed back to Kafka). Unit tests swap Kafka for `direct:quotes`, the DLQ for `mock:dead-letter` and Postgres for in-memory H2 (see `src/test/resources/config/application.yml`), and never call the real site. H2 has no `INSERT ... ON CONFLICT`, so real inserts are only tested in the ITs.
- `QuotesRestRouteTest`, `ApiDocsTest`, `ObservabilityTest` – start the embedded server on a random port and call the API, its OpenAPI document and Swagger UI, and the actuator endpoints over HTTP.
- `static/api-docs.html` – the Swagger UI page.
- `monitoring/` – Prometheus's scrape config, and Grafana's provisioned data source and dashboard.
- `QuotesStreamingIT` – Testcontainers starts a real Kafka and Postgres; runs the whole scrape → Kafka → save flow twice, waits for the consumer with a `NotifyBuilder`, checks each quote is published and saved once, then checks the counters and calls the REST API against Postgres.
- `EarthquakesStreamingIT` – on real Kafka and Postgres: the saved feed through both earthquake routes, a revision replacing a saved event while a late, older copy changes nothing, then the counters and bounding-box queries for JSON and KML.
- `QuotesRedeliveryIT` – on real Kafka and Postgres: a simulated database outage is retried until the quote is saved, while a non-JSON message and a quote Postgres rejects end up on the DLQ topic, without blocking the messages behind them.

## CI

GitHub Actions runs `./mvnw verify` (unit + integration tests), then a second job checks `docker-compose.yml`, the Prometheus config (`promtool`) and the Grafana dashboard JSON, and builds the Docker image with a layer cache. The image is not pushed anywhere yet.
