# My Notes

Things I've learned from Claude

## Table of Contents

- [Docker Commands](#docker-commands)
- [Git Commands](#git-commands)
- [Kafka Notes](#kafka-notes)
  - [Notes from PR 23](#notes-from-pr-23)
  - [Kafka Incident Streams](#kafka-incident-streams)
  - [How the streams work](#how-the-streams-work)
- [Apache Avro Integration](#apache-avro-integration)
- [Swagger Test Script](#swagger-test-script)
- [Turn on compression](#turn-on-compression)
- [Writing a custom field serializer](#writing-a-custom-field-serializer)
- [Check Dependency Versions](#check-dependency-versions)
- [Vulnerability Scanners](#vulnerability-scanners)

## Docker Commands

```bash
# Run Chrome in headless mode to generate a PNG of the webpage specified
docker run --rm --network host \
  -v /tmp/shots:/out \
  zenika/alpine-chrome:latest \
  --no-sandbox --hide-scrollbars \
  --window-size=1280,1500 \
  --virtual-time-budget=3000 \
  --screenshot=/out/page.png \
  http://localhost:8080/

  
```

## Git Commands

```bash
# Delete a local branch. -d refuses if the branch isn't merged, so you can't lose work by accident
git branch -d my-branch

# Delete it on GitHub
git push origin --delete my-branch

# Drop your local references to branches that were deleted on GitHub
git fetch --prune

```

## Kafka Notes

### Notes from PR 23
A sixth pipeline: open incidents from the Oneida County (NY) 911 Center's live activity feed. It also builds two ideas from docs/next-steps.md, and each idea is its own KML layer:

- Idea 4, a second consumer group on an existing topic: IncidentAlertRoute reads the incidents topic in its own group, next to the persist route.
  - It raises alerts for serious incidents: Priority Dispatch levels D and E, plus types such as structure fires and shootings.
  - Alerts are logged at WARN, counted, and kept in incident_alerts. When the incident closes, its alert is marked ended.
- Idea 1, Kafka Streams windowed aggregation: IncidentCountsTopology counts incidents per town in one-hour tumbling windows, by each incident's creation time.
  - A state store of incidents already counted dedupes republished incidents.
  - groupBy(town) sends the stream through a repartition topic.
  - The counts live in a window store backed by a changelog topic, and every change also goes to the incident-counts topic.
  - /api/incident-counts reads the store directly (an interactive query) and answers 503 while Streams is rebalancing.

```
page -> IncidentFeedRoute -> "incidents" (compacted; tombstone when closed)
   group camel-playground-incidents        -> Postgres incidents          -> /api/incidents(.kml)
   group camel-playground-incident-alerts  -> Postgres incident_alerts    -> /api/incident-alerts(.kml)
   Kafka Streams camel-playground-incident-counts -> window store + "incident-counts" -> /api/incident-counts(.kml)
```

Each layer has its own network link, and all three are in /api/network-link.kml. The front page, README (pipeline section, Kafka ideas table, things to try, configuration) and docs/next-steps.md are updated.

### Kafka Incident Streams
What you get in Google Earth. "Two separate feeds" means ideas 1 and 4 each get their own KML layer and network link. A third layer, the incidents themselves, sits underneath them. All three are also in /api/network-link.kml.

|Layer  |Kafka idea	|Endpoints|
|-------|-----------|---------|
|Incidents (the base layer), a folder per category	|compacted topic, with a tombstone when an incident closes	|/api/incidents(.kml)
|Incident alerts, open and closed	idea |4: a second consumer group on the incidents topic	|/api/incident-alerts(.kml)
|Incidents per town per hour, a circle per town sized by its count	|idea 1: Kafka Streams counting in one-hour windows by when each incident was created	|/api/incident-counts(.kml)

### How the streams work
How the counts work. Kafka Streams keeps a store of incidents it has already counted, so an incident published again isn't counted twice. Grouping by town sends the stream through a repartition topic. The counts live in a window store that Kafka rebuilds from a changelog topic after a restart. The /api/incident-counts endpoint reads that store directly, so the counts are never in Postgres. The README's "Learning Kafka here" table has a row for each of these ideas. "Things to try" has commands to compare the three consumer groups and to replay just the alerts group.

## Apache Avro Integration

Idea 2 from docs/next-steps.md: the earthquakes topic moves from JSON to Avro, with Confluent Schema Registry in docker compose. There are two commits, so the history tells the story:

1. JSON to Avro (schema version 1). The new schema mirrors the old JSON message field for field.
2. Schema evolution (version 2). Adds felt, the count of "Did You Feel It?" reports, with a default of null. This change is compatible in both directions.

**How it fits together**

- Schema: src/main/avro/earthquake.avsc. avro-maven-plugin generates EarthquakeEvent from it. The app keeps its own Earthquake record, and EarthquakeAvro converts between the two.
- Registry: schema-registry (cp-schema-registry 8.4.1, which is built on Kafka 4.4) runs on localhost:8085. Kafka UI is pointed at it, so it can decode messages and show the schemas.
- Serialization in the routes: AvroTopicSerde wraps Confluent's serializer and deserializer, and the routes call it. The Kafka endpoints carry plain bytes. This makes three things work:
  - A message that isn't Avro, or names an unknown schema, reaches Camel's error handling and is dead-lettered. With the deserializer on the endpoint, it would fail inside the consumer's poll instead.
  - An unreachable registry (SchemaRegistryUnavailableException) is retried like a database outage and never dead-lettered.
  - Unit tests carry real Avro over direct:, using Confluent's in-memory mock:// registry.
- Wire format: the bytes are Schema Registry's standard format (magic byte, schema id, Avro), so any registry-aware tool reads them. A message is about 185 bytes, against about 390 as JSON.
- New column: felt gets a column. ALTER TABLE ... ADD COLUMN IF NOT EXISTS adds it to existing databases (it works on both Postgres and H2).

**Things worth knowing**

- **Trusted classes**: since 1.12.1, Avro only creates classes it was told to trust. AvroTopicSerde trusts the generated class's package.
- **Generated schema** differs from the file: the generated class's schema adds "avro.java.string": "String" to string fields, so to the registry it's a different schema from the .avsc file. The IT registers what the app actually sends.
- **Auto-registration**: the app registers the schema itself when it first publishes. That's fine for a playground. The README notes that shared registries usually register from CI instead.
- **Extra repository**: Confluent's serializers come from Confluent's Maven repository (added to the pom), not Maven Central.
- Generated code is excluded from SpotBugs and PMD.

## Swagger Test Script

This was generated for me

```javascript
// Builds each operation's request with swagger-client (the library Swagger UI uses),
// the way "Try it out" does, then sends it and reports whether it stays same-origin.
const SwaggerClient = require(process.argv[2] + '/node_modules/swagger-client');
const page = 'http://localhost:8080';
const specUrl = page + '/api/openapi.json';

(async () => {
  const spec = await (await fetch(specUrl)).json();
  const quote = (await (await fetch(page + '/api/quotes?limit=1')).json())[0];
  const samples = { id: quote && quote.id };
  let problems = 0;
  for (const [path, ops] of Object.entries(spec.paths)) {
    for (const [method, op] of Object.entries(ops)) {
      const parameters = {};
      for (const p of op.parameters || []) {
        if (p.in === 'path') parameters[p.name] = samples[p.name];
      }
      const req = SwaggerClient.buildRequest({ spec, operationId: op.operationId, parameters, contextUrl: specUrl });
      const sameOrigin = new URL(req.url).origin === page;
      const res = await fetch(req.url, { method: req.method, headers: { ...req.headers, Origin: page }, redirect: 'manual' });
      const ok = sameOrigin && res.status === 200;
      if (!ok) problems++;
      console.log(`${ok ? 'ok  ' : 'FAIL'} ${req.method} ${req.url} -> ${res.status} ${res.headers.get('content-type')}${sameOrigin ? '' : '  (CROSS-ORIGIN)'}`);
    }
  }
  console.log(problems ? `${problems} problem(s)` : 'every request same-origin and 200');
})().catch(e => { console.error(e); process.exit(1); });

```

## Turn on compression

```yml
server:
  compression:
    enabled: true
    mime-types: application/json
    min-response-size: 2KB
```

## Writing a custom field serializer

```java
@JsonFilter("fields")
public record Earthquake(...) { }
```

```java 
var filters = new SimpleFilterProvider().addFilter("fields",
        SimpleBeanPropertyFilter.filterOutAllExcept(Set.of("id", "magnitude", "time")));
String json = mapper.writer(filters).writeValueAsString(quakes);
// [{"id":"us7000u78j","magnitude":null,"time":"2026-12-21T..."}]
```

Then here's the general answer:

- To leave out unset fields: use @JsonInclude(NON_NULL) on the class, or set it on the ObjectMapper for every class. Fields that hold null are skipped when the object is written. Use wrapper types such as Integer and Boolean, not primitives, because a primitive is never null.
- Where it breaks down: when null is also a real value, such as "unknown", leaving it out loses that meaning. That's what makes Earthquake an awkward case, since its magnitude can be null.
- To choose fields at write time: use @JsonFilter, or @JsonView for a few fixed field sets. This keeps complete objects and decides which fields to write when serializing, instead of building partial objects. It's the usual choice for "return only these fields" in an API.
- For incoming partial data, such as PATCH requests: JsonNullable<T> tells "absent" apart from "explicitly null".

In most cases @JsonInclude(NON_NULL) is all you need. The other options matter only when null has a meaning of its own.

## Check Dependency Versions

```bash
mvn versions:display-dependency-updates
mvn versions:display-plugin-updates
```

## Vulnerability Scanners

Scanners that flag known vulnerabilities (CVEs)
These report problems rather than opening update PRs. They're useful in CI, and often a requirement at companies.

- **OWASP Dependency-Check**: has a Maven plugin, and can fail the build when it finds CVEs above a severity you choose.
- **OSV-Scanner (Google) and Trivy (Aqua)**: check dependency files and container images against public vulnerability databases.
OWASP Dependency-Track: a server that collects SBOMs (lists of the components in each build, often made with the CycloneDX Maven plugin) and tracks vulnerabilities across many projects.
- **Commercial****: Snyk, Mend, Sonatype (Nexus Lifecycle) and JFrog Xray. Your company may already pay for one, especially if it uses Nexus or Artifactory.
- **Built into the platform**: GitLab has dependency scanning in its higher tiers, and Azure DevOps has GitHub Advanced Security for Azure DevOps.