# CamelPlayground

A learning playground for [Apache Camel](https://camel.apache.org/) and [Kafka](https://kafka.apache.org/) on Spring Boot. Six pipelines run side by side, each with Kafka between fetching and saving:

- quotes scraped from https://quotes.toscrape.com/
- earthquakes from the [USGS feed](https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php)
- active weather alerts from the [National Weather Service](https://www.weather.gov/documentation/services-web-api)
- active fires from [NASA FIRMS](https://firms.modaps.eosdis.nasa.gov/)
- the position of the International Space Station, from [wheretheiss.at](https://wheretheiss.at/)
- open incidents from the [Oneida County (NY) 911 Center's live activity feed](https://oneidacountyny.gov/departments/emergency-services/911-center-live-activity-feed/), with alerts for serious ones and counts per town per hour from Kafka Streams

The last five are also served to Google Earth as live KML layers. Each one uses Kafka differently, so between them they show most of what Kafka does: see [Learning Kafka here](#learning-kafka-here).

## Stack

- Java 25
- Spring Boot 4.2
- Camel Spring Boot 4.24
- Jsoup for HTML parsing, Jackson for the GeoJSON feeds, JTS for the weather alerts' areas, camel-sql + Postgres for storage
- Kafka (camel-kafka) between fetching and saving, with topics declared by the app and Kafka UI to look inside. Messages are JSON (camel-jackson3), except the earthquakes', which are Avro with Confluent Schema Registry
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

timer -> HTTP GET USGS feed -> parse GeoJSON -> split -> skip if this revision was seen -> Avro
      (schema registered in Schema Registry) -> Kafka "earthquakes"              (EarthquakeFeedRoute)
Kafka "earthquakes" -> Avro (schema fetched by id) -> Earthquake -> validate -> MERGE into Postgres
                                                                                 (PersistEarthquakeRoute)
                         \--- can never be saved ---> Kafka "earthquakes.dlq"     (DeadLetterRoute)
GET /api/earthquakes(.kml) -> SELECT within a bounding box -> JSON, or KML       (EarthquakesRestRoute)

timer -> HTTP GET NWS active alerts -> parse -> compare with saved alerts
      -> new ones: area from their zones (fetched once, simplified) -> JSON -> Kafka "weather-alerts"
      -> ended ones: tombstone (key, null value)  -> Kafka "weather-alerts"      (WeatherAlertFeedRoute)
Kafka "weather-alerts" (compacted) -> MERGE, or DELETE on a tombstone           (PersistWeatherAlertRoute)
GET /api/weather-alerts(.kml) -> areas overlapping the view -> JSON, or KML      (WeatherAlertsRestRoute)

timer -> HTTP GET FIRMS 24-hour CSV -> parse -> keep the new detections
      -> one exchange, a list of records -> Kafka "fires" (batched, zstd)         (FireFeedRoute)
Kafka "fires" -> 3 consumers in parallel -> MERGE into Postgres                  (PersistFireRoute)
GET /api/fires(.kml) -> SELECT within a bounding box -> JSON, or KML             (FiresRestRoute)

timer (5 s) -> HTTP GET ISS position -> JSON -> Kafka "iss-positions" (kept 6 h) (IssPositionRoute)
Kafka "iss-positions", from the beginning -> in-memory track, no database        (IssTrackRoute)
GET /api/iss(.kml) -> the track -> JSON, or KML                                   (IssRestRoute)

timer -> HTTP GET the 911 Center's page -> Jsoup parse -> compare with saved incidents
      -> new or changed: JSON -> Kafka "incidents" (compacted), oldest first
      -> closed: tombstone (key, null value) -> Kafka "incidents"                (IncidentFeedRoute)
Kafka "incidents", group 1 -> MERGE, or DELETE on a tombstone                  (PersistIncidentRoute)
Kafka "incidents", group 2 -> serious? -> log, count, INSERT an alert; mark it ended on a tombstone
                                                                                 (IncidentAlertRoute)
Kafka "incidents", Kafka Streams -> first sightings -> group by town (repartition)
      -> 1-hour windows by creation time -> count -> state store, and Kafka "incident-counts"
                                                                  (IncidentCounts, IncidentCountsTopology)
GET /api/incidents(.kml), /api/incident-alerts(.kml) -> SELECT -> JSON, or KML
GET /api/incident-counts(.kml) -> read the state store (interactive query) -> JSON, or KML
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

Failures are handled as for quotes, with `earthquakes.dlq` as the dead-letter topic: messages that are not Avro, or have no id, no times or an impossible position, are dead-lettered at once. Both persist routes get these rules from `AtLeastOnceRouteBuilder`.

### Avro and Schema Registry

The earthquakes topic is the one topic in **Avro**, with its schema kept in **Confluent Schema Registry** (in compose, on http://localhost:8085). The other topics stay JSON, for comparison.

- **The schema** is [`src/main/avro/earthquake.avsc`](src/main/avro/earthquake.avsc). `avro-maven-plugin` generates a Java class from it, `EarthquakeEvent`, before compiling. The app goes on using its own `Earthquake` record and converts at the edge (`EarthquakeAvro`), so the topic's contract and the app's types can change separately.
- **On the wire**, a message is a 0 byte, the 4-byte id of the schema it was written with, then the record in Avro's binary encoding. The encoding has no field names: an earthquake is about 185 bytes, against about 390 as JSON.
- **Writing** registers the schema the first time, as a new version of the subject `earthquakes-value` (topic name plus `-value`), if the registry doesn't have it yet. **Reading** fetches the writer's schema by the id in the message, once (it is cached), and resolves it against the schema the app was built with. So a message written with another version still reads, as long as the two versions are compatible.
- **Compatibility** is the registry's rule for which new versions a subject accepts. It is `BACKWARD` by default: a consumer on the new schema must be able to read messages written with the old one. `FORWARD` is the opposite (old consumers read new messages), and `FULL` is both. A new version that breaks the rule is refused, and the producer fails before writing anything.
- **Version 2** shows a change made safely. It added `felt`, how many people reported feeling the earthquake to USGS's *Did You Feel It?*. The field is a union with null, with a default of null:
  - The app on version 2 reads version 1 messages still on the topic, and `felt` takes the default (BACKWARD).
  - An app still on version 1 reads version 2 messages and skips the field it doesn't know (FORWARD).
  - `EarthquakeSchemaEvolutionTest` shows both directions. Version 1 is kept in `src/test/resources/avro/`.
- **Failures:**
  - A message that isn't Avro (such as a JSON earthquake from before the topic moved to Avro), or that names a schema the registry doesn't have, can never be read, so it is dead-lettered at once.
  - If the registry can't be reached, the message is retried and redelivered like a database outage, and never dead-lettered.
  - To tell these apart, the routes do the Avro conversion themselves (`AvroTopicSerde`, wrapping Confluent's serializer and deserializer), and the Kafka endpoints carry plain bytes. Configured on the endpoint instead, a bad message would fail inside the Kafka consumer, before the route's error handling could dead-letter it.
- **Unit tests** need no registry. `schema-registry.url` is `mock://...`, Confluent's in-memory registry, so the messages on the `direct:` endpoints are real Avro.

Two details you may trip over:
- Since Avro 1.12.1, Avro only creates classes it was told to trust, so `AvroTopicSerde` trusts the generated class's package.
- The generated class's schema adds an `"avro.java.string": "String"` property to each string field. That makes it a different schema from the `.avsc` file to the registry, so register what the app sends (`EarthquakeEvent.getClassSchema()`), not the file.

### Google Earth

The app serves each layer as KML, which Google Earth reads. The quickest way in is **http://localhost:8080/api/network-link.kml**, which holds a network link for every layer, each with its own refresh:

| Layer | KML | Network link | Reloads |
|---|---|---|---|
| Earthquakes | `/api/earthquakes.kml` | `/api/earthquakes/network-link.kml` | every minute, and when the view stops |
| Weather alerts | `/api/weather-alerts.kml` | `/api/weather-alerts/network-link.kml` | every minute, and when the view stops |
| Fires | `/api/fires.kml` | `/api/fires/network-link.kml` | every 10 minutes, and when the view stops |
| ISS | `/api/iss.kml` | `/api/iss/network-link.kml` | every 5 seconds |
| 911 incidents | `/api/incidents.kml` | `/api/incidents/network-link.kml` | every minute, and when the view stops |
| 911 incident alerts | `/api/incident-alerts.kml` | `/api/incident-alerts/network-link.kml` | every minute, and when the view stops |
| 911 incidents per town per hour | `/api/incident-counts.kml` | `/api/incident-counts/network-link.kml` | every minute |

Every layer has one folder per band (of magnitude, severity, or fire radiative power), so the Places panel works as the legend and a band can be switched off. Every placemark has a time, so Google Earth's time slider can play the day back. Taking the earthquakes as the example:

- `/api/earthquakes.kml` is the earthquakes themselves. Each has a placemark at its epicentre, sized and colored by magnitude, with the place, time, depth and a link to the USGS event page. The placemarks sit in one folder per magnitude band, so the Places panel works as the legend and a band can be switched off. Each placemark has a time, so Google Earth's time slider can play the day back.
- `/api/earthquakes/network-link.kml` is a small file that tells Google Earth to keep loading the first one. It reloads every 60 seconds, and again a second after you stop moving the map, asking only for what is in view (Google Earth adds `bbox=west,south,east,north`).

To use it, install [Google Earth Pro](https://www.google.com/earth/about/versions/) (the desktop app; the web version cannot load network links from `localhost`), start the app, then either:

- open http://localhost:8080/api/network-link.kml (or one layer's link) in a browser and open the downloaded file with Google Earth Pro, or
- in Google Earth Pro, choose **Add > Network Link** and paste the same URL.

"CamelPlayground" appears under Temporary Places. To keep it, drag it into My Places. The link's filters can be set on the URL, and they carry over to every reload: for example `network-link.kml?minMagnitude=2.5&hours=12`. The network link points back at the host and port it was fetched from, so if you put the app behind a proxy, open the link through the proxy as well.

### Weather alerts

Every minute the feed route fetches the NWS's [active alerts](https://api.weather.gov/alerts/active), about 700 watches, warnings and advisories, and compares them with the alerts saved in Postgres. An alert not saved yet is published to the `weather-alerts` topic, keyed by its id. A saved alert that is no longer active, because it expired or a newer one replaced it, is published as a **tombstone**: its key with a null value. The persist route MERGEs an alert, and deletes the row when its tombstone arrives. NWS alerts never change (an update is a new alert with a new id), so the id is all the identity needed.

Only about one alert in thirty comes with a polygon. The rest name the forecast zones they cover, so before publishing, the feed route fetches the outline of each zone it has not seen (`WeatherZones`), simplifies it to about 500 m with JTS, keeps it in the `weather_zones` table, and merges an alert's zones into one area. Simplifying matters: one coastal zone is 4.5 MB of GeoJSON, more than Kafka's default 1 MB message limit, and simplified it is a few kilobytes. The first fetch after a fresh start fetches about 900 zones, which takes a few minutes; after that only new zones are fetched. A zone that fails to fetch is left out of the alert's area and tried again for the next alert that needs it.

The message carries the whole alert, area included, so the consumer needs nothing else (event-carried state transfer). The NWS asks every client for a `User-Agent` with a way to reach whoever runs it: set `weather-alerts.user-agent` to your own contact.

### Fires

Every 15 minutes the feed route fetches NASA FIRMS's file of the past 24 hours' fire detections from the MODIS instruments, about 10,000 a day (each VIIRS file has ten times as many; see `fires.feed-url`). It keeps the detections not published before, and sends them to the `fires` topic as **one exchange whose body is a list of records**. Camel hands every record to the Kafka producer at once, and the producer batches and compresses them, rather than waiting for the broker to acknowledge each before sending the next.

Detections have no id, so one is made from the satellite, the time and the position. They are keyed by that id, which spreads them evenly over the topic's three partitions, and **three consumers** in one group (`consumersCount=3`) save them in parallel, one partition each. Nothing about fires needs ordering, so nothing is lost by spreading them out. The feed route remembers what it published in memory, not in Postgres (10,000 new keys a day would grow forever), so after a restart it publishes the whole file once more, and the MERGE ignores what is already saved. `FirePurgeRoute` deletes detections older than three days.

### International Space Station

Every 5 seconds the position route asks wheretheiss.at where the ISS is, and publishes the answer to `iss-positions`: one key, one partition, kept for 6 hours. There is **no database**. Each app instance reads the topic into an in-memory track (`IssTrack`, the last 95 minutes, about one orbit), and on every start reads it again from the oldest position the topic still has, so the track is rebuilt from Kafka. In Google Earth the ISS sits at its real height, about 420 km up, with a line down to the ground, its track in space and its ground track below.

(open-notify.org, the other well-known ISS API, was about 60° of longitude off when this was written; wheretheiss.at matched a propagation of the ISS's published orbit to a tenth of a degree.)

### Oneida County 911 incidents

Every minute, as often as the page offers to refresh itself, the feed route GETs the Oneida County 911 Center's [live activity feed](https://oneidacountyny.gov/departments/emergency-services/911-center-live-activity-feed/) and reads its table of incidents in progress with Jsoup: sequence number, time, status, type, agencies sent, and a location with the latitude and longitude the page's own map uses. The town is the part of the location after its last comma. Each incident gets a category, from its [Priority Dispatch](https://en.wikipedia.org/wiki/Medical_Priority_Dispatch_System) code when its type starts with one (`09E01-CARDIAC ARREST` is medical; protocols 51 to 81 are fire) and otherwise from the first agency sent. The id is the sequence number and the creation time together, because sequence numbers are per agency.

Then it works like the weather alerts: new incidents, and saved ones whose details changed (another agency sent, say), go to the compacted `incidents` topic, and incidents no longer listed go as tombstones. New ones are published oldest first, so Kafka Streams sees time move forward. Only the page is fetched: the site's `robots.txt` asks automated clients to keep away from the `/_incidents` endpoint behind it.

Three consumer groups read the topic, each with offsets of its own:

- **`camel-playground-incidents`** (`PersistIncidentRoute`) keeps the `incidents` table, the open incidents.
- **`camel-playground-incident-alerts`** (`IncidentAlertRoute`) raises an alert for a serious incident: Priority Dispatch level D or E, or a type such as a structure fire or shooting (`incident-alerts.determinants` and `.types`). It logs the alert at WARN, counts it in `incident.alerts.raised`, and inserts it into `incident_alerts`, which keeps it after the incident closes and marks when it did. This is the second consumer group on an existing topic: it reads every message the persist route reads, without taking any from it.
- **`camel-playground-incident-counts`**, a **Kafka Streams** application (`IncidentCountsTopology`, run by `IncidentCounts`), counts incidents per town in one-hour windows by when each was created, not when it arrived. A state store of incidents already counted stops one being counted twice when it is published again with new details. Grouping by town re-keys the stream, so Kafka Streams writes it through a **repartition topic**; the counts live in a window **state store**, backed by a **changelog topic** that rebuilds it after a restart. Every change to a count also goes to the `incident-counts` topic. `/api/incident-counts` reads the store directly (an **interactive query**), so the counts are never in Postgres. An incident created more than two hours (`incident-counts.grace`) before the newest one seen is too late to count.

The page is public, but it is about real people's emergencies: keep what the app saves on your machine, and don't publish the data or the layers. The test fixtures use the page's real markup with made-up incidents.

## Learning Kafka here

If you know RabbitMQ, the biggest difference is that a Kafka topic is a **log**, not a queue. Consuming a message does not remove it: every consumer keeps its own position (its **offset**) in the log, and messages stay until the topic's retention or compaction removes them. Most of what follows comes from that. Here is where the project uses each idea:

| Kafka idea | Where it is used | Compared with RabbitMQ |
|---|---|---|
| **Topics are declared**, with partitions and settings | `KafkaTopicDeclarer` creates or updates every topic in `kafka-topics` (`application.yml`) before any route starts. Compose turns off the broker's auto-creation | Like declaring queues and exchanges on startup |
| **Partitions** and **keys** | Each message's key picks its partition (a hash of the key), so one key's messages stay in order. Quotes are keyed by author, earthquakes by event, alerts by alert | No equivalent; the nearest is a consistent-hash exchange in front of several queues |
| **Consumer groups** share a topic's partitions | Each persist route is one group. The fires group runs 3 consumers on 3 partitions; a 4th would sit idle | Competing consumers on one queue, but the unit of sharing is a partition, not a message |
| **A group per instance** for fan-out | `iss.consume-uri` ends its group id in a random UUID, so every app instance gets every position | A fanout exchange with an exclusive queue per consumer |
| **Offsets** and **commits** | Persist routes commit an offset only after saving or dead-lettering (`AtLeastOnceRouteBuilder`), so a crash means a message is delivered again, never lost | Manual acks; but Kafka acknowledges a position, not one message |
| **Replay** | `IssTrackRoute` uses `seekTo=BEGINNING` and commits nothing, so it reads the whole topic on every start | Not possible: an acked message is gone |
| **Retention** | `iss-positions` keeps 6 hours (`retention.ms`), `fires` 3 days. Kafka deletes whole segments, so `segment.ms` is set below the retention | Message TTL, but here nothing is "consumed away" first |
| **Compaction** and **tombstones** | `weather-alerts` has `cleanup.policy=compact`: Kafka keeps the latest message per key, and a tombstone (null value) eventually removes the key. The topic *is* the set of active alerts | No equivalent; the nearest is a last-value cache |
| **Batching** and **compression** | `FireFeedRoute` sends a fetch's detections as one batch; `fires.publish-uri` sets `lingerMs`, `producerBatchSize` and `compressionCodec=zstd` | Publisher confirms in batches; no built-in compression |
| **Idempotence** at the consumer | Every persist route's MERGE makes a repeated message harmless, as at-least-once delivery requires | The same: redeliveries happen there too |
| **Dead-letter topics** | `*.dlq`, written by `DeadLetterRoute`, with headers saying why | Dead-letter exchanges, which the broker handles for you |
| **Schemas** and **a schema registry** | `earthquakes` carries Avro, each message naming its schema by an id that Schema Registry resolves; the schema is versioned under the subject `earthquakes-value` | No equivalent; messages are bytes, with a content type at most |
| **Schema evolution** and **compatibility modes** | Version 2 of the earthquake schema added `felt` with a default, so old and new messages and consumers mix freely. The registry refuses a version that breaks the subject's rule (BACKWARD, FORWARD, FULL, or their `_TRANSITIVE` forms, which check every earlier version, not just the last) | No equivalent: every consumer must cope with whatever arrives |
| **A second consumer group** on a topic | `IncidentAlertRoute` reads `incidents` in a group of its own, beside the persist route's: both get every message, each at its own offsets. A new group with `autoOffsetReset=earliest` starts from the oldest message the topic still holds | A second queue bound to the exchange; but a queue only gets messages published after it was bound |
| **Kafka Streams** and **windows** | `IncidentCountsTopology` counts incidents per town in one-hour tumbling windows by event time (a `TimestampExtractor` reads the incident's creation time), with a grace period for late ones | No equivalent: RabbitMQ Streams can replay, but processing is up to you |
| **State stores** and **changelog topics** | The counts and the incidents already counted are in state stores; Kafka Streams writes every change to a compacted changelog topic and rebuilds the stores from it after a restart | No equivalent |
| **Repartitioning** | `groupBy(town)` changes the key, so Kafka Streams sends the stream through an internal `...-by-town-repartition` topic, so that each town's incidents meet on one partition | No equivalent |
| **Interactive queries** | `/api/incident-counts` reads the window store from the running app (`streams.store(...)`), and answers 503 while it rebalances | No equivalent |

### Things to try

With `docker compose up --build` running, **Kafka UI** at **http://localhost:8081** shows every topic, its partitions and settings, the messages on it, and each consumer group's offsets and lag. Or use the command-line tools in the Kafka container:

```bash
K="docker compose exec kafka /opt/kafka/bin"
# Each topic's partitions and settings, as the app declared them
$K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic weather-alerts
# A group's position and lag on each partition: the fires' three consumers each have one
$K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group camel-playground-fires
# Watch tombstones arrive: an ended alert prints its key and "null"
$K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic weather-alerts \
  --property print.key=true --property key.separator=' => ' | cut -c1-120
# Replay: stop the app, move the alerts group back to the start, start the app. It reads
# the whole compacted topic again and the table ends up the same: only the active alerts
docker compose stop app
$K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group camel-playground-weather-alerts \
  --topic weather-alerts --reset-offsets --to-earliest --execute
docker compose start app
```

The incidents topic has three consumer groups on it. Compare them, then replay just the alerts group: the alerts route goes back over every incident the compacted topic still holds, and its insert-only MERGE raises nothing twice:

```bash
K="docker compose exec kafka /opt/kafka/bin"
for g in camel-playground-incidents camel-playground-incident-alerts camel-playground-incident-counts; do
  $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $g
done
# Kafka Streams' internal topics: the repartition topic and the stores' changelogs
$K/kafka-topics.sh --bootstrap-server localhost:9092 --list | grep incident-counts
# Every change to a count, keyed by town and hour
$K/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic incident-counts --from-beginning \
  --property print.key=true --property key.separator=' => '
docker compose stop app
$K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group camel-playground-incident-alerts \
  --topic incidents --reset-offsets --to-earliest --execute
docker compose start app
```

Schema Registry has a REST API on http://localhost:8085. Kafka UI shows the schemas under **Schema Registry**; to see an earthquake decoded on the topic, pick **SchemaRegistry** as the value serde above its messages:

```bash
R=http://localhost:8085
curl -s $R/subjects                                     # ["earthquakes-value"]
curl -s $R/subjects/earthquakes-value/versions          # [1,2] once version 2 has published
curl -s $R/subjects/earthquakes-value/versions/latest | jq -r .schema | jq .
curl -s $R/config                                       # {"compatibilityLevel":"BACKWARD"}
# Would the registry accept a schema with a new field that has no default? (No: old
# messages have no value for it.) The same question with a default answers true
NEW=$(curl -s $R/subjects/earthquakes-value/versions/latest | jq -r .schema \
  | jq -c '.fields += [{"name":"sig","type":"int"}]')
curl -s -X POST -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
  --data "$(jq -n --arg s "$NEW" '{schema: $s}')" $R/compatibility/subjects/earthquakes-value/versions/latest
```

To try a change for real, edit `src/main/avro/earthquake.avsc` (and `EarthquakeAvro`'s two mappings), rebuild the app with `docker compose up -d --build app`, and watch the next new earthquake register a version, or fail to publish if the registry refuses it.

To see a consumer group share its partitions, run a second instance of the app on your machine beside the one in compose (it uses compose's Kafka and Postgres on localhost): `./mvnw spring-boot:run -Dspring-boot.run.arguments=--server.port=8090`. In Kafka UI, each group's partitions are then split between two members, and moved back when you stop it (a **rebalance**). The ISS groups are the exception: each instance has its own, and reads every position.

## REST API

http://localhost:8080/ lists every endpoint below, with example requests to click. It's `src/main/resources/static/index.html`, and `IndexPageTest` fails if a path in the OpenAPI document is missing from it, so add a new endpoint there too.

| Request | Returns |
|---|---|
| `GET /api/quotes` | Saved quotes, newest first. Optional `tag` (a whole tag, case ignored), `author` (case ignored) and `limit` (1–100, default 20) |
| `GET /api/quotes/{id}` | One quote, or 404 |
| `GET /api/earthquakes` | Saved earthquakes, newest first. Optional `bbox` (`west,south,east,north` in degrees; west greater than east crosses the antimeridian), `minMagnitude`, `hours` (1–720, default 24) and `limit` (1–5000, default 500) |
| `GET /api/earthquakes.kml` | The same, with the same parameters, as KML for Google Earth |
| `GET /api/earthquakes/network-link.kml` | A Google Earth network link to the KML (see [Google Earth](#google-earth)); takes `minMagnitude`, `hours` and `limit` |
| `GET /api/weather-alerts` | Active weather alerts, most severe first, each with its area as GeoJSON. Optional `bbox` (alerts whose area overlaps it), `minSeverity` (`Extreme`, `Severe`, `Moderate`, `Minor` or `Unknown`) and `limit` (1–5000, default 1000) |
| `GET /api/weather-alerts.kml`, `/api/weather-alerts/network-link.kml` | The same as KML, and its network link |
| `GET /api/fires` | Fire detections, most intense first. Optional `bbox`, `minFrp` (fire radiative power, MW), `hours` (1–72, default 24) and `limit` (1–20000, default 5000) |
| `GET /api/fires.kml`, `/api/fires/network-link.kml` | The same as KML, and its network link |
| `GET /api/iss` | The ISS's current position and its track over the last orbit, oldest first |
| `GET /api/iss.kml`, `/api/iss/network-link.kml` | The same as KML, and its network link |
| `GET /api/incidents` | Open Oneida County 911 incidents, newest first. Optional `bbox`, `category` (`POLICE`, `FIRE`, `MEDICAL` or `OTHER`) and `limit` (1–1000, default 500) |
| `GET /api/incidents.kml`, `/api/incidents/network-link.kml` | The same as KML, a folder per category, and its network link |
| `GET /api/incident-alerts` | Alerts raised for serious incidents, newest first, open or closed. Optional `bbox`, `hours` (1–168, default 24) and `limit` (1–1000, default 500) |
| `GET /api/incident-alerts.kml`, `/api/incident-alerts/network-link.kml` | The same as KML, open and closed in two folders, and its network link |
| `GET /api/incident-counts` | Incidents per town per hour from the Kafka Streams state store, newest hour first. Optional `hours` (1–48, default 24) and `town` (case ignored). 503 while Kafka Streams is starting |
| `GET /api/incident-counts.kml`, `/api/incident-counts/network-link.kml` | The same as KML, a circle per town sized by its count and a folder per hour, and its network link |
| `GET /api/network-link.kml` | One network link for each layer |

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

The same REST DSL declarations describe the API: camel-openapi-java serves an OpenAPI 3 document at `/api/openapi.json`, and **http://localhost:8080/api-docs.html** shows it in Swagger UI (from the `swagger-ui` webjar), where you can try each request. `/swagger-ui.html` redirects there. The document's server is relative, so Swagger UI sends its requests to the host it was loaded from; behind a proxy that sets `X-Forwarded-Host` and `X-Forwarded-Proto`, it is the proxy's address.

## Health and metrics

| Endpoint | Shows |
|---|---|
| `/actuator/health` | Overall status, plus Postgres, disk and each Camel check (context, every route and consumer, including the Kafka consumer) |
| `/actuator/health/readiness` | Whether the app has started and is ready for requests, leaving out Postgres and Kafka. The Dockerfile's `HEALTHCHECK` calls it, so `docker compose ps` shows the app as `healthy` |
| `/actuator/health/liveness` | Whether the app is running (the probe a Kubernetes liveness check would call) |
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
- `weather.alerts.published`, `.ended`, `.saved`, `.deleted`, `.dead.lettered`: new alerts published, ended ones tombstoned, rows saved and deleted, dead letters
- `weather.zones.fetched`, `weather.zones.failed`: zone outlines fetched, and fetches that failed
- `fires.published`, `.duplicates`, `.batches`, `.saved`, `.purged`, `.dead.lettered`: detections published or skipped, batches sent, rows saved and purged, dead letters
- `iss.positions.published`, `.tracked`, `.duplicates`, `iss.fetch.failures`: positions published, added to the track or already in it, and failed fetches

All of them are registered at 0 when the app starts, so Prometheus sees each one before it first goes up.

### Grafana

`docker compose up` also starts Prometheus (**http://localhost:9090**), which scrapes `/actuator/prometheus` every 15 s, and Grafana (**http://localhost:3000**, no login needed to look; `admin`/`admin` to edit). Grafana opens on the CamelPlayground dashboard:

- **Quotes**: tiles for quotes saved, published, skipped as duplicates, pages scraped and dead-lettered over the time range (dead letters turn red), then the quote flow and dead letters per minute
- **Earthquakes**, **Weather alerts**, **Fires** and **International Space Station**: the same for each of those pipelines
- **Camel routes**: exchanges, failed exchanges and mean time per exchange for each pipeline route, in three rows of at most seven routes (the REST routes show in "API requests")
- **API and JVM**: API requests by endpoint and status, and heap in use

The data source and dashboard are provisioned from `monitoring/grafana/`. Edits made in Grafana last until it restarts; to keep one, export the dashboard's JSON over `monitoring/grafana/dashboards/camel-playground.json`. In compose, the app waits 20 s before its first scrape and its first fetch of each feed (`SCRAPER_DELAY`, `EARTHQUAKES_DELAY` and so on), so that Prometheus has seen the counters at 0 first.

## Prerequisites

- **JDK 25** to build and test. The Maven Wrapper downloads Maven, but not a JDK.
- **Docker** for the integration tests (Testcontainers), for `docker compose`, and to build the image.
- Internet access for the app itself, which scrapes https://quotes.toscrape.com/ and fetches from earthquake.usgs.gov, api.weather.gov, firms.modaps.eosdis.nasa.gov, api.wheretheiss.at and oneidacountyny.gov. The tests call none of them.
- **Google Earth Pro**, to see the earthquakes on the globe (optional).

## Build and test

```bash
./mvnw test                          # unit tests only (no Docker needed)
./mvnw verify                        # unit tests + integration tests (needs Docker for Testcontainers) + SpotBugs + PMD
./mvnw -DskipTests -DskipITs verify  # just SpotBugs and PMD
./mvnw spotbugs:gui                  # browse SpotBugs findings (after a verify)
./mvnw test -Dtest=QuotesRestRouteTest                                        # one unit test class
./mvnw verify -Dtest=none -Dsurefire.failIfNoSpecifiedTests=false -Dit.test=QuotesStreamingIT   # one IT
./mvnw package -DskipTests           # just the jar: target/camel-playground-0.0.1-SNAPSHOT.jar
docker build -t camel-playground .   # just the image (builds the jar inside; needs no local JDK)
```

`./mvnw` (`mvnw.cmd` on Windows) is the Maven Wrapper: it downloads the Maven version pinned in `.mvn/wrapper/maven-wrapper.properties` on first use, so no local Maven install is needed. A full `verify` takes about two minutes, most of it starting containers. The integration tests run the same Postgres and Kafka images as `docker-compose.yml`, which they read the image names from (`ComposeImages`), so a version bump there applies to them too.

### Static analysis and CI checks

`verify` fails on any finding from two analyzers. SpotBugs reads the compiled bytecode for likely bugs such as null dereferences; exclusions, each with its reason, are in `config/spotbugs/exclude.xml`. PMD reads the source for error-prone patterns; its rules are in `config/pmd/ruleset.xml`.

GitHub Actions also runs:

- **CodeQL** (`.github/workflows/codeql.yml`): GitHub's analyzer for security and code-quality issues.
- **Trivy** (in the `docker` job of `ci.yml`): scans the built image's Alpine packages and jars for known CVEs, and the Dockerfile and compose file for misconfigurations. The build fails on a HIGH or CRITICAL CVE that has a fix available.
- **An SBOM**: a CycloneDX list of everything in the image, saved as an artifact on each run.
- **Dependabot** (`.github/dependabot.yml`): weekly pull requests updating Maven dependencies, actions and Docker images.

Findings from CodeQL and Trivy are under the repository's **Security → Code scanning** tab. CI and CodeQL also run every Monday, because new CVEs are published against code and images that haven't changed.

## Run it locally

### Everything in Docker

```bash
docker compose up --build   # Postgres, Kafka, Kafka UI, the app, Prometheus and Grafana
docker compose down         # stop and remove the containers (Kafka's topics go with them)
docker compose down -v      # ...and delete the Postgres volume: everything saved, and the idempotent repositories
```

| Service | From your machine |
|---|---|
| Front page | http://localhost:8080/: what the project is, and every URL below with what it does |
| REST API | http://localhost:8080/api/ (`quotes`, `earthquakes`, `weather-alerts`, `fires`, `iss`, `incidents`, `incident-alerts`, `incident-counts`, each map layer also as `.kml`) |
| Swagger UI | http://localhost:8080/api-docs.html (or `/swagger-ui.html`, which redirects there) |
| Actuator | http://localhost:8080/actuator/health, `/actuator/prometheus` |
| Google Earth network links | http://localhost:8080/api/network-link.kml (every layer) |
| Kafka UI | http://localhost:8081 |
| Schema Registry | http://localhost:8085 (its REST API, for example `/subjects`) |
| Grafana | http://localhost:3000 |
| Prometheus | http://localhost:9090 |
| Postgres | `localhost:5432`, database `camelplayground`, user and password `camel` |
| Kafka | `localhost:9092` (other containers use `kafka:29092`) |

### App on your machine, Postgres and Kafka in Docker

```bash
docker compose up -d postgres kafka schema-registry
./mvnw spring-boot:run   # or: java -jar target/camel-playground-0.0.1-SNAPSHOT.jar
```

The defaults in `application.yml` already point at `localhost:5432`, `localhost:9092` and `localhost:8085`, so nothing needs setting. Prometheus and Grafana run only in the first setup, as they scrape the app at `app:8080` inside compose.

### Upgrading Postgres

The Postgres volume is mounted at `/var/lib/postgresql`, and the image keeps its data in a directory named for its major version, `/var/lib/postgresql/<major>/docker`. A new major version can't read an older one's data, so after Dependabot bumps `postgres` in `docker-compose.yml` from one major version to the next, the database starts empty in a new directory beside the old one. Before you pull that change, dump the database while the old version is still running:

```bash
docker compose stop app
docker compose exec -T postgres pg_dump -U camel -d camelplayground -Fc > camelplayground.dump
```

Then start the new version and restore into it before the app starts, so `schema.sql` doesn't create empty tables first:

```bash
docker compose up -d --wait postgres
docker compose exec -T postgres pg_restore -U camel -d camelplayground --no-owner < camelplayground.dump
docker compose up -d app
```

Or don't keep anything: the feeds fill the tables again within minutes, though only with what the feeds still list (the past week of earthquakes, the past day of fires). The old version's directory stays in the volume until you delete it. A minor version (19.0 to 19.1) uses the same data, so it needs none of this.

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
# The most severe weather alerts, the most intense fires, and the ISS now
curl -s 'localhost:8080/api/weather-alerts?minSeverity=Severe&limit=3' | head -c 600; echo
curl -s 'localhost:8080/api/fires?limit=3'
curl -s localhost:8080/api/iss | head -c 300; echo
```

See [Things to try](#things-to-try) for looking inside Kafka.

## Configuration

Settings live in `src/main/resources/application.yml`. Any of them can be overridden without rebuilding, either as an environment variable or as a `--name=value` argument (for example `--scraper.period=10000`). An environment variable is the setting's name in upper case with `.` turned into `_`. Dashes differ: for this app's own settings (`scraper.*`, `quotes.*`, `earthquakes.*`, `weather-alerts.*`, `fires.*`, `iss.*`, `heartbeat.*`) a `-` also becomes `_` (`scraper.max-pages` is `SCRAPER_MAX_PAGES`). For Spring's and Camel's settings the dash is dropped (`camel.health.exposure-level` is `CAMEL_HEALTH_EXPOSURELEVEL`). The table gives each name.

| Setting | Environment variable | Default | What it does |
|---|---|---|---|
| `spring.datasource.url` | `SPRING_DATASOURCE_URL` | `jdbc:postgresql://localhost:5432/camelplayground` | The Postgres database. `schema.sql` creates its tables on startup |
| `spring.datasource.username` / `.password` | `SPRING_DATASOURCE_USERNAME` / `_PASSWORD` | `camel` / `camel` | Its login |
| `camel.component.kafka.brokers` | `CAMEL_COMPONENT_KAFKA_BROKERS` | `localhost:9092` | The Kafka bootstrap servers |
| `schema-registry.url` | `SCHEMA_REGISTRY_URL` | `http://localhost:8085` | Confluent Schema Registry, for the earthquakes' Avro schemas; `mock://<name>` for an in-memory one, as in the unit tests |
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
| `weather-alerts.url` | `WEATHER_ALERTS_URL` | the NWS's active alerts | Any api.weather.gov alerts query, such as `.../alerts/active?area=WA` for one state |
| `weather-alerts.user-agent` | `WEATHER_ALERTS_USER_AGENT` | `CamelPlayground (a learning project)` | Sent to the NWS, which asks for a way to reach you: put a site or email address in it |
| `weather-alerts.period`, `.delay`, `.enabled` | `WEATHER_ALERTS_PERIOD`, ... | `60000`, `5000`, `true` | As for earthquakes |
| `weather-alerts.zone-tolerance` | `WEATHER_ALERTS_ZONE_TOLERANCE` | `0.005` | How far, in degrees, a simplified zone outline may stray from the NWS's |
| `weather-alerts.topic`, `.publish-uri`, `.consume-uri`, `.dlq-uri`, `.retry.delay` | `WEATHER_ALERTS_TOPIC`, ... | `weather-alerts`, ... | As for earthquakes; the topic is compacted |
| `fires.feed-url` | `FIRES_FEED_URL` | FIRMS's MODIS 24-hour global file | Or a VIIRS file: ten times the detections, at 375 m instead of 1 km |
| `fires.period`, `.delay`, `.enabled` | `FIRES_PERIOD`, ... | `900000`, `5000`, `true` | How often to fetch; FIRMS adds detections as satellites pass, a few times an hour |
| `fires.keep-hours`, `.purge-period` | `FIRES_KEEP_HOURS`, ... | `72`, `3600000` | How long detections are kept, and how often older ones are deleted |
| `fires.remembered` | `FIRES_REMEMBERED` | `250000` | Detections the feed route remembers as published |
| `fires.topic`, `.publish-uri`, `.consume-uri`, `.dlq-uri`, `.retry.delay` | `FIRES_TOPIC`, ... | `fires`, ... | The publish URI holds the batching and compression settings, the consume URI `consumersCount=3` |
| `iss.url`, `.period`, `.delay`, `.enabled` | `ISS_URL`, ... | wheretheiss.at, `5000`, `5000`, `true` | Where and how often to ask for the ISS's position; wheretheiss.at asks for no more than one request a second |
| `iss.track-minutes` | `ISS_TRACK_MINUTES` | `95` | How much of the track to show: about one orbit |
| `iss.topic`, `.publish-uri`, `.consume-uri` | `ISS_TOPIC`, ... | `iss-positions`, ... | The consume URI gives each instance a group of its own and reads from the beginning |
| `incidents.url`, `.user-agent` | `INCIDENTS_URL`, ... | the 911 Center's page, `CamelPlayground (a learning project)` | The page to read, and who is asking |
| `incidents.period`, `.delay`, `.enabled` | `INCIDENTS_PERIOD`, ... | `60000`, `5000`, `true` | As for earthquakes; the page refreshes itself every minute |
| `incidents.topic`, `.publish-uri`, `.consume-uri`, `.dlq-uri`, `.retry.delay` | `INCIDENTS_TOPIC`, ... | `incidents`, ... | As for weather alerts; the topic is compacted |
| `incident-alerts.consume-uri`, `.dlq-uri`, `.retry.delay` | `INCIDENT_ALERTS_CONSUME_URI`, ... | the incidents topic, in a group of its own | The alert route's consumer |
| `incident-alerts.determinants`, `.types` | `INCIDENT_ALERTS_DETERMINANTS`, ... | `D,E`, a pattern of serious types | Which incidents raise an alert: Priority Dispatch levels, and a regular expression matched against the whole type |
| `incident-counts.enabled` | `INCIDENT_COUNTS_ENABLED` | `true` | Run the Kafka Streams counts (off in unit tests: the counts endpoints then answer with none) |
| `incident-counts.application-id`, `.state-dir` | `INCIDENT_COUNTS_APPLICATION_ID`, ... | `camel-playground-incident-counts`, a temp folder | Kafka Streams' group id and internal topic prefix, and its local files |
| `incident-counts.topic`, `.grace`, `.retention` | `INCIDENT_COUNTS_TOPIC`, ... | `incident-counts`, `2h`, `48h` | Where every change to a count goes; how late an incident still counts; how many hours the store keeps |
| `kafka-topics.declare` | `KAFKA_TOPICS_DECLARE` | `true` | Create the topics, or bring their settings up to date, on startup |
| `kafka-topics.replication-factor` | `KAFKA_TOPICS_REPLICATIONFACTOR` | `1` | Copies of each partition: 1 for compose's single broker, 3 on a real cluster |
| `kafka-topics.topics` | (in `application.yml`) | every topic | Each topic's name, partitions and settings |
| `heartbeat.period` | `HEARTBEAT_PERIOD` | `5000` | Milliseconds between heartbeat log lines |
| `management.endpoints.web.exposure.include` | `MANAGEMENT_ENDPOINTS_WEB_EXPOSURE_INCLUDE` | `health,info,metrics,prometheus,camelroutes` | Which actuator endpoints are served |
| `camel.health.exposure-level` | `CAMEL_HEALTH_EXPOSURELEVEL` | `full` | How much of each Camel health check `/actuator/health` shows |

The unit tests override some of these (H2 instead of Postgres, `direct:` instead of Kafka, the scraper and feeds off, no topics declared) in `src/test/resources/config/application.yml`.

## Deploying

So far the app only runs on your machine with `docker compose`. CI builds the image on every push but does not push it to a registry, and there are no deployment manifests. To run it somewhere else:

- **Image:** build it with `docker build -t camel-playground .`, or push the one CI builds by adding a registry login and `push: true` to the `docker` job in `.github/workflows/ci.yml`. The image runs as a non-root user, listens on 8080 and sizes its heap from the container's memory limit (`-XX:MaxRAMPercentage=75`).
- **Needs:** Postgres (any recent version: the tables are created on startup), Kafka, and Confluent Schema Registry (`SCHEMA_REGISTRY_URL`). The app declares its topics on startup, so its Kafka user needs permission to create topics and change their settings; otherwise create them first, as listed in `kafka-topics` in `application.yml`, and set `KAFKA_TOPICS_DECLARE=false`. Set `KAFKA_TOPICS_REPLICATIONFACTOR=3` on a cluster of three or more brokers. The app registers the earthquake schema itself when it first publishes; a shared registry usually turns that off (`auto.register.schemas=false`) and registers schemas from CI instead, so that a refused change fails the build rather than the running app. Outbound HTTPS to quotes.toscrape.com, earthquake.usgs.gov, api.weather.gov, firms.modaps.eosdis.nasa.gov, api.wheretheiss.at and oneidacountyny.gov.
- **Set:** `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD` and `CAMEL_COMPONENT_KAFKA_BROKERS`, at least.
- **Health checks:** `/actuator/health/liveness` and `/actuator/health/readiness` for an orchestrator's probes; `/actuator/health` for the full picture.
- **More than one instance:** every instance consumes from the same Kafka group, so they share the topic's partitions (3, as declared) and each quote is saved once. Every instance also scrapes the whole site. The shared idempotent repository still publishes each quote once (if two instances race on a quote, one adds its key and the other sees a duplicate), but to fetch the site only once, set `SCRAPER_ENABLED=false` on all but one. The same goes for each feed (`EARTHQUAKES_ENABLED`, `WEATHER_ALERTS_ENABLED`, `FIRES_ENABLED`, `ISS_ENABLED`, `INCIDENTS_ENABLED`). The fires' repository is in memory, one per instance, so without that each instance would publish every detection (the MERGE would still save each once). The ISS track is the exception: every instance reads every position, as its consumer group is its own. The incident counts' Kafka Streams instances share the work too, each holding the counts of some partitions, so with more than one instance `/api/incident-counts` shows only the towns whose counts are on the instance that answers; serving them all would take querying the other instances.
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
- `routes/EarthquakeFeedRoute` – producer: timer → HTTP GET of the USGS feed → `EarthquakeFeedParser` → split → idempotent consumer keyed by id and revision → Avro → Kafka, keyed by event id.
- `routes/PersistEarthquakeRoute` – consumer: Kafka → Avro → `Earthquake` → `EarthquakeValidator` → `MERGE` into the `earthquakes` table, keeping the newest revision.
- `routes/EarthquakesRestRoute` – the earthquakes API: JSON, KML (`templates/earthquakes.kml.ftlx`, from the model `earthquakes/KmlDocument` builds) and the network link (`templates/network-link.kml.ftlx`); `earthquakes/EarthquakeQuery` parses and checks the parameters.
- `src/main/avro/earthquake.avsc` – the earthquakes topic's Avro schema; `avro/AvroTopicSerde` writes and reads a topic's Avro values in Schema Registry's format, and `earthquakes/EarthquakeAvro` converts between `Earthquake` and the generated `EarthquakeEvent`.
- `earthquakes/` – also `Earthquake` (the record, with its revision key and SQL parameters), `EarthquakesConfiguration` (the `publishedEarthquakes` repository and the counters) and `InvalidEarthquakeException`.
- `kafka/KafkaTopicDeclarer`, `kafka/KafkaTopicsProperties` – declare the `kafka-topics` on startup with Kafka's Admin client.
- `routes/WeatherAlertFeedRoute`, `routes/PersistWeatherAlertRoute`, `routes/WeatherAlertsRestRoute` – the weather alerts: fetch and compare, publish alerts and tombstones; MERGE or DELETE; the API. `weather/` has the record, the parser, `WeatherZones` (the zone outlines, kept in memory and Postgres), the query, the severity scale and the KML model.
- `routes/FireFeedRoute`, `routes/PersistFireRoute`, `routes/FirePurgeRoute`, `routes/FiresRestRoute` – the fires: fetch and batch-publish; save with three consumers; delete old ones; the API. `fires/` has the record, the CSV parser, the in-memory `publishedFires` repository, the query and the KML model.
- `routes/IssPositionRoute`, `routes/IssTrackRoute`, `routes/IssRestRoute` – the ISS: fetch and publish; replay into `iss/IssTrack`; the API and KML.
- `routes/IncidentFeedRoute`, `routes/PersistIncidentRoute`, `routes/IncidentAlertRoute`, `routes/IncidentsRestRoute`, `routes/IncidentAlertsRestRoute`, `routes/IncidentCountsRestRoute` – the 911 incidents: read the page and publish; save; raise alerts in a second consumer group; the APIs. `incidents/` has the record, the page parser, the categories and alert rules, the Kafka Streams topology (`IncidentCountsTopology`) and its lifecycle and queries (`IncidentCounts`), and the KML models.
- `routes/NetworkLinkRoute` – `/api/network-link.kml`, every layer's network link in one file.
- `geo/` – shared by the map layers: `BoundingBox` and `QueryParameters` (parsing), `GeoJson` and `Areas` (areas with JTS), `Kml` and `NetworkLinks` (KML helpers and the network-link model). `db/SqlValues` converts timestamps and numbers for SQL.
- `templates/*.kml.ftlx` – the FreeMarker templates of every KML document.
- `routes/QuotesRestRoute` – REST DSL declarations, plus the `direct:` routes behind them that run the camel-sql queries; `quotes/StoredQuote` is a saved row as JSON.
- `quotes/Quote`, `quotes/QuoteParser`, `quotes/QuoteNormalizer`, `quotes/InvalidQuoteException` – the POJO (with its fingerprint), the Jsoup parsing and the tidy-up and validation step; `schema.sql` creates the tables on startup.
- `Dockerfile` – multi-stage: Maven builds the jar, then only the JRE and the layered jar go into the runtime image (runs as a non-root user).
- `docker-compose.yml` – Postgres, single-node Kafka (KRaft, no ZooKeeper, no topic auto-creation), Kafka UI, the app, Prometheus and Grafana, with health checks so the app waits for Postgres and Kafka.
- `QuoteParserTest`, `QuoteNormalizerTest` – plain JUnit tests; the parser runs against a saved page in `src/test/resources/fixtures`.
- `EarthquakeFeedParserTest`, `EarthquakeValidatorTest`, `EarthquakeQueryTest` – plain JUnit tests; the parser reads three real events saved from the USGS feed.
- `AvroTopicSerdeTest`, `EarthquakeSchemaEvolutionTest` – Avro with an in-memory registry: the wire format, which messages can never be read, a registry that can't be reached; a version 1 message read by version 2, and a version 2 message by a version 1 reader.
- `EarthquakeFeedRouteTest`, `PersistEarthquakeRouteTest` – the earthquake routes on their own: an unchanged event skipped, a revision published again, the `MERGE` (on H2) keeping the newest revision, and bad messages dead-lettered.
- `EarthquakesRestRouteTest` – the earthquakes API over HTTP: bounding boxes (including across the antimeridian), the KML parsed back as XML, and the network link, followed to the KML it points at.
- `ScrapeQuotesRouteTest`, `PersistQuoteRouteTest` – AdviceWith + mock endpoint tests of each route on its own: paging through a saved two-page site (`Fixtures.pageAt`), dedupe across scrapes, and each kind of failure (dead-lettered, retried, or handed back to Kafka). Unit tests swap Kafka for `direct:quotes`, the DLQ for `mock:dead-letter` and Postgres for in-memory H2 (see `src/test/resources/config/application.yml`), and never call the real site. H2 has no `INSERT ... ON CONFLICT`, so real inserts are only tested in the ITs.
- `QuotesRestRouteTest`, `ApiDocsTest`, `ObservabilityTest` – start the embedded server on a random port and call the API, its OpenAPI document and Swagger UI, and the actuator endpoints over HTTP.
- `static/api-docs.html` – the Swagger UI page; `WebConfiguration` redirects `/swagger-ui.html` to it.
- `monitoring/` – Prometheus's scrape config, and Grafana's provisioned data source and dashboard.
- `QuotesStreamingIT` – Testcontainers starts a real Kafka and Postgres; runs the whole scrape → Kafka → save flow twice, waits for the consumer with a `NotifyBuilder`, checks each quote is published and saved once, then checks the counters and calls the REST API against Postgres.
- `IssPositionParserTest`, `IssTrackTest`, `WeatherAlertParserTest`, `AreasTest`, `FireFeedParserTest` – plain JUnit tests of the new parsers, the track, and the geometry (on two real, adjacent NWS zones).
- `IssRoutesTest`, `WeatherAlertRoutesTest`, `FireRoutesTest` – each pipeline's routes together, the outside service faked: the track served over HTTP; zones fetched once and kept across a restart, a tombstone deleting an ended alert; a fetch published as one batch of records, then only the new ones, and old detections purged.
- `WeatherAlertsRestRouteTest`, `FiresRestRouteTest`, `NetworkLinkRouteTest` – the endpoints over HTTP; the last follows every layer's link to its KML.
- `IncidentPageParserTest`, `IncidentAlertRulesTest`, `IncidentCountsTopologyTest` – the page parser on a fixture of made-up incidents in the page's markup; which incidents raise alerts; the Kafka Streams topology on `TopologyTestDriver` (no broker): windows by creation time, the mean position, an incident counted once however often it is published, late ones dropped.
- `IncidentRoutesTest`, `IncidentsRestRoutesTest` – the incident routes together, each published message handed to both consumers as two groups would get it; the three layers' endpoints over HTTP.
- `GeoFeedsStreamingIT` – on real Kafka and Postgres: the topics as declared (compaction, retention, partitions), a tombstone through the compacted topic, a batch of fires spread over partitions and saved by three consumers, the ISS track rebuilt by replaying its topic, and the incidents saved, alerted and counted by three consumer groups, one of them Kafka Streams.
- `EarthquakesStreamingIT` – on real Kafka, Schema Registry and Postgres: the saved feed through both earthquake routes, a revision replacing a saved event while a late, older copy changes nothing, then the counters and bounding-box queries for JSON and KML; the schema's version in the registry and an old JSON message dead-lettered; and which schema changes the registry accepts under BACKWARD, FORWARD and FULL.
- `QuotesRedeliveryIT` – on real Kafka and Postgres: a simulated database outage is retried until the quote is saved, while a non-JSON message and a quote Postgres rejects end up on the DLQ topic, without blocking the messages behind them.

## CI

GitHub Actions runs `./mvnw verify` (unit + integration tests), then a second job checks `docker-compose.yml`, the Prometheus config (`promtool`) and the Grafana dashboard JSON, and builds the Docker image with a layer cache. The image is not pushed anywhere yet.
