package com.elihusmails.camelplayground.earthquakes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.elihusmails.camelplayground.ComposeImages;
import com.elihusmails.camelplayground.earthquakes.avro.EarthquakeEvent;
import com.elihusmails.camelplayground.quotes.Fixtures;
import com.elihusmails.camelplayground.routes.EarthquakeFeedRoute;
import com.elihusmails.camelplayground.routes.PersistEarthquakeRoute;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.builder.NotifyBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The earthquakes pipeline end to end on a real Kafka, Schema Registry and Postgres:
 * the saved feed (with its times moved to now) through the feed route, Avro on
 * Kafka, the MERGE, and back out of the KML endpoint; then what the registry keeps
 * and which changes to the schema it would accept. Only the timer and USGS are faked.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "earthquakes.period=77777",
    "kafka-topics.declare=true", // as the app does, so topics get their declared partitions
    // Undo the unit-test direct: endpoints so messages really go through Kafka
    "earthquakes.publish-uri=kafka:${earthquakes.topic}?valueSerializer=" + EarthquakesStreamingIT.BYTES,
    "earthquakes.consume-uri=kafka:${earthquakes.topic}?groupId=earthquakes-it&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true"
        + "&valueDeserializer=org.apache.kafka.common.serialization.ByteArrayDeserializer",
    "earthquakes.dlq-uri=kafka:${earthquakes.topic}.dlq?valueSerializer=" + EarthquakesStreamingIT.BYTES,
})
@UseAdviceWith
@Testcontainers
class EarthquakesStreamingIT {

    static final String BYTES = "org.apache.kafka.common.serialization.ByteArraySerializer";

    private static final Pattern EPOCH_MILLIS = Pattern.compile("\"(time|updated)\": (\\d+)");

    /** Lets Schema Registry reach Kafka at kafka:19092, container to container. */
    private static final Network NETWORK = Network.newNetwork();

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer(ComposeImages.of("postgres"));

    @Container
    static KafkaContainer kafka = new KafkaContainer(ComposeImages.of("kafka"))
        .withNetwork(NETWORK)
        .withListener("kafka:19092");

    @Container
    static GenericContainer<?> schemaRegistry = new GenericContainer<>(ComposeImages.of("schema-registry"))
        .withNetwork(NETWORK)
        .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:19092")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
        .withExposedPorts(8081)
        .dependsOn(kafka)
        .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(2)));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
        registry.add("schema-registry.url", EarthquakesStreamingIT::registryUrl);
    }

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MeterRegistry meters;

    @Autowired
    private EarthquakeAvro avro;

    // The containers stop before Spring closes the context, so close the Kafka
    // clients now: a producer closed after its broker has gone waits forever
    @AfterEach
    void stopCamel() {
        // Only after the test that started it: stopping it before would stop the
        // ProducerTemplate the other test needs
        if (camelContext.getStatus().isStarted()) {
            camelContext.stop();
        }
    }

    @Test
    void feedEventsAndTheirRevisionsAreSavedAndServedAsKml() throws Exception {
        AtomicReference<String> feed = new AtomicReference<>(recent(Fixtures.read(Fixtures.EARTHQUAKES_FEED)));
        AdviceWith.adviceWith(camelContext, EarthquakeFeedRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:fetch-earthquakes");
            route.weaveById("fetch-feed").replace().process(exchange -> exchange.getMessage().setBody(feed.get()));
        });
        NotifyBuilder firstThree = new NotifyBuilder(camelContext)
            .fromRoute(PersistEarthquakeRoute.ROUTE_ID).whenDone(3).create();
        camelContext.start();
        camelContext.getRouteController().startRoute(EarthquakeFeedRoute.ROUTE_ID);

        // Fetch twice: the second fetch publishes nothing new
        producer.sendBody("direct:fetch-earthquakes", null);
        producer.sendBody("direct:fetch-earthquakes", null);
        assertThat(firstThree.matches(60, TimeUnit.SECONDS)).as("3 earthquakes consumed").isTrue();
        assertThat(jdbc.queryForObject("SELECT count(*) FROM earthquakes", Integer.class)).isEqualTo(3);

        // USGS reviews the California event; then an out-of-date copy arrives late
        NotifyBuilder twoMore = new NotifyBuilder(camelContext)
            .fromRoute(PersistEarthquakeRoute.ROUTE_ID).whenDone(2).create();
        String californiaUpdated = updatedOf(feed.get(), "ci41592288");
        feed.set(feed.get().replace("\"mag\": 1.09", "\"mag\": 1.2")
            .replace("\"updated\": " + californiaUpdated, "\"updated\": " + (Long.parseLong(californiaUpdated) + 60_000)));
        producer.sendBody("direct:fetch-earthquakes", null);
        Instant longAgo = Instant.parse("2026-01-01T00:00:00Z");
        producer.sendBodyAndHeader("kafka:earthquakes?valueSerializer=" + BYTES, avro.serialize(new Earthquake(
            "ci41592288", 0.5, null, null, longAgo, longAgo, -117.2, 34.0, null, null, null, null, null, false, null)),
            KafkaConstants.KEY, "ci41592288");
        assertThat(twoMore.matches(60, TimeUnit.SECONDS)).as("revision and late copy consumed").isTrue();

        assertThat(jdbc.queryForObject("SELECT magnitude FROM earthquakes WHERE id = 'ci41592288'", Double.class))
            .as("the revision replaced the first version; the late copy changed nothing").isEqualTo(1.2);
        assertThat(meters.get("earthquakes.published").counter().count()).isEqualTo(4);
        assertThat(meters.get("earthquakes.duplicates").counter().count()).isEqualTo(5);
        assertThat(meters.get("earthquakes.saved").counter().count()).isEqualTo(4);

        // The bounding-box queries on Postgres: California, then Indonesia
        assertThat(get("/api/earthquakes.kml?bbox=-125,32,-114,42")).contains("<name>M 1.2</name>")
            .doesNotContain("M 5.7");
        String indonesia = get("/api/earthquakes.kml?bbox=120,-10,140,0&minMagnitude=4.5");
        assertThat(indonesia).contains("<name>M 5.7</name>").contains("M 6 and over (0)")
            .contains("M 4.5 to 6 (1)");
        assertThat(get("/api/earthquakes?bbox=170,-25,-170,-10")).isEqualTo("[]");

        // The feed route registered the schema the first time it published: version 1
        // of the subject earthquakes-value, under the registry's default rule, BACKWARD
        assertThat(registry("GET", "/subjects/earthquakes-value/versions", null)).isEqualTo("[1]");
        assertThat(registry("GET", "/config", null)).contains("\"compatibilityLevel\":\"BACKWARD\"");

        // A JSON earthquake, as the topic held before it moved to Avro, is dead-lettered
        producer.sendBodyAndHeader("kafka:earthquakes", "{\"id\":\"old\",\"magnitude\":3.1}",
            KafkaConstants.KEY, "old");
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
            assertThat(meters.get("earthquakes.dead.lettered").counter().count()).isEqualTo(1));
    }

    @Test
    void theRegistryAcceptsOnlyChangesThatKeepOldMessagesReadable() throws Exception {
        // A subject of this test's own, so the other test's subject keeps one version
        String subject = "/subjects/evolution-test-value";
        String v1 = java.nio.file.Files.readString(java.nio.file.Path.of("src/test/resources/avro/earthquake-v1.avsc"));
        registry("POST", subject + "/versions", v1);

        // BACKWARD (the default): a consumer with the new schema must read messages
        // written with the old one. Version 2, the app's, adds felt with a default:
        // old messages get null. Accepted, as version 2
        String v2 = EarthquakeEvent.getClassSchema().toString();
        assertThat(isCompatible(subject, v2)).isTrue();
        registry("POST", subject + "/versions", v2);
        assertThat(registry("GET", subject + "/versions", null)).isEqualTo("[1,2]");

        // A new field with no default is refused: old messages have nothing to give it
        assertThat(isCompatible(subject, withField(v2, "{\"name\":\"sig\",\"type\":\"int\"}"))).isFalse();
        assertThat(isCompatible(subject,
            withField(v2, "{\"name\":\"sig\",\"type\":[\"null\",\"int\"],\"default\":null}"))).isTrue();
        // So is changing a field's type to one Avro can't promote the old one to
        String magnitude = "{\"name\":\"magnitude\",\"type\":[\"null\",\"double\"]";
        assertThat(v2).contains(magnitude);
        assertThat(isCompatible(subject,
            v2.replace(magnitude, "{\"name\":\"magnitude\",\"type\":[\"null\",\"string\"]"))).isFalse();

        // The subject's rule decides. FORWARD asks the opposite: consumers still on
        // the old schema must read messages written with the new one. They skip a
        // field they don't know, so the new field needs no default now...
        String sigWithoutDefault = withField(v2, "{\"name\":\"sig\",\"type\":\"int\"}");
        setCompatibility(subject, "FORWARD");
        assertThat(isCompatible(subject, sigWithoutDefault)).isTrue();
        // ...and FULL asks both, so it needs one again
        setCompatibility(subject, "FULL");
        assertThat(isCompatible(subject, sigWithoutDefault)).isFalse();
    }

    private static void setCompatibility(String subject, String level) throws Exception {
        String config = "/config" + subject.substring("/subjects".length());
        assertThat(call("PUT", config, "{\"compatibility\":\"" + level + "\"}")).contains(level);
    }

    /** The schema with one more field, at the end. */
    private static String withField(String schema, String field) {
        int end = schema.lastIndexOf(']');
        return schema.substring(0, end) + "," + field + "]" + schema.substring(end + 1);
    }

    /** Whether the registry would accept the schema as the subject's next version. */
    private static boolean isCompatible(String subject, String schema) throws Exception {
        String answer = registry("POST", "/compatibility" + subject + "/versions/latest", schema);
        assertThat(answer).contains("is_compatible");
        return answer.contains("\"is_compatible\":true");
    }

    private static String registryUrl() {
        return "http://" + schemaRegistry.getHost() + ":" + schemaRegistry.getMappedPort(8081);
    }

    /** A call to the registry's REST API; a schema is sent as {"schema": "..."}. */
    private static String registry(String method, String path, String schema) throws Exception {
        return call(method, path, schema == null ? null
            : tools.jackson.databind.json.JsonMapper.builder().build()
                .writeValueAsString(java.util.Map.of("schema", schema)));
    }

    private static String call(String method, String path, String body) throws Exception {
        HttpRequest.Builder request = HttpRequest.newBuilder(URI.create(registryUrl() + path))
            .header("Content-Type", "application/vnd.schemaregistry.v1+json");
        if (body != null) {
            request.method(method, HttpRequest.BodyPublishers.ofString(body));
        }
        HttpResponse<String> response = HttpClient.newHttpClient().send(request.build(),
            HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("%s %s: %s", method, path, response.body()).isEqualTo(200);
        return response.body();
    }

    /** The feed with each event's times moved to the last few hours, keeping their order. */
    private static String recent(String feed) {
        long shift = Instant.now().toEpochMilli() - 1797690000000L;
        Matcher m = EPOCH_MILLIS.matcher(feed);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            m.appendReplacement(out, "\"" + m.group(1) + "\": " + (Long.parseLong(m.group(2)) + shift));
        }
        return m.appendTail(out).toString();
    }

    private static String updatedOf(String feed, String id) {
        // In the feed, an event's "updated" comes just before its eventpage url
        int at = feed.lastIndexOf("\"updated\": ", feed.indexOf("eventpage/" + id));
        Matcher m = Pattern.compile("\"updated\": (\\d+)").matcher(feed);
        assertThat(m.find(at)).isTrue();
        return m.group(1);
    }

    private String get(String path) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("status of %s: %s", path, response.body()).isEqualTo(200);
        return response.body();
    }
}
