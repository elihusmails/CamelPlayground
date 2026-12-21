package com.elihusmails.camelplayground;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.geo.KmlXml;
import com.elihusmails.camelplayground.incidents.IncidentCounts;
import com.elihusmails.camelplayground.iss.IssTrack;
import com.elihusmails.camelplayground.quotes.Fixtures;
import com.elihusmails.camelplayground.routes.FireFeedRoute;
import com.elihusmails.camelplayground.routes.IncidentFeedRoute;
import com.elihusmails.camelplayground.routes.IssPositionRoute;
import com.elihusmails.camelplayground.routes.IssTrackRoute;
import com.elihusmails.camelplayground.routes.WeatherAlertFeedRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.streams.KafkaStreams;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The ISS, weather alert, fire and incident pipelines on a real Kafka and Postgres,
 * for what the unit tests' direct: endpoints and H2 cannot show: the topics as
 * declared, a tombstone through a compacted topic, a batch of fires spread over
 * partitions and saved by three consumers, the ISS track rebuilt by replaying its
 * topic, and the incidents read by two consumer groups and by Kafka Streams.
 * Only the timers and the outside services are faked.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "iss.period=66661",
    "kafka-topics.declare=true",
    // Undo the unit-test direct: and mock: endpoints, as in application.yml
    "iss.publish-uri=kafka:${iss.topic}",
    "iss.consume-uri=kafka:${iss.topic}?groupId=it-iss-${random.uuid}&seekTo=BEGINNING&autoCommitEnable=false",
    "weather-alerts.publish-uri=kafka:${weather-alerts.topic}",
    "weather-alerts.consume-uri=kafka:${weather-alerts.topic}?groupId=it-weather&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
    "weather-alerts.dlq-uri=kafka:${weather-alerts.topic}.dlq",
    "fires.publish-uri=kafka:${fires.topic}?compressionCodec=zstd&lingerMs=50",
    "fires.consume-uri=kafka:${fires.topic}?groupId=it-fires&consumersCount=3&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
    "fires.dlq-uri=kafka:${fires.topic}.dlq",
    "incidents.publish-uri=kafka:${incidents.topic}",
    "incidents.consume-uri=kafka:${incidents.topic}?groupId=it-incidents&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
    "incidents.dlq-uri=kafka:${incidents.topic}.dlq",
    "incident-alerts.consume-uri=kafka:${incidents.topic}?groupId=it-incident-alerts&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
    "incident-alerts.dlq-uri=kafka:${incidents.topic}.dlq",
    "incident-counts.enabled=true",
    "incident-counts.application-id=it-incident-counts-${random.uuid}",
    "incident-counts.state-dir=${java.io.tmpdir}/it-kafka-streams-${random.uuid}",
})
@UseAdviceWith
@Testcontainers
class GeoFeedsStreamingIT {

    private static final String SURF = "urn:oid:2.49.0.1.840.0.1b89e4b6b732f8b79fac81fafa82f0b2bc545f68.001.2";
    private static final String ZONES = "https://api.weather.gov/zones/forecast/";

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer(ComposeImages.of("postgres"));

    @Container
    static KafkaContainer kafka = new KafkaContainer(ComposeImages.of("kafka"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
    }

    private static final AtomicReference<String> issAnswer = new AtomicReference<>();
    private static final AtomicReference<String> alertsAnswer = new AtomicReference<>();
    private static final AtomicReference<String> firesAnswer = new AtomicReference<>();
    private static final AtomicReference<String> incidentsAnswer = new AtomicReference<>();
    private static CamelContext startedContext;

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private IssTrack track;

    @Autowired
    private IncidentCounts incidentCounts;

    @BeforeEach
    void startCamel() throws Exception {
        if (camelContext.getStatus().isStarted()) {
            return;
        }
        AdviceWith.adviceWith(camelContext, IssPositionRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:fetch-iss");
            route.weaveById("fetch-iss-position").replace().process(e -> e.getMessage().setBody(issAnswer.get()));
        });
        AdviceWith.adviceWith(camelContext, WeatherAlertFeedRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:fetch-weather-alerts");
            route.weaveById("fetch-weather-alerts").replace().process(e -> e.getMessage().setBody(alertsAnswer.get()));
        });
        AdviceWith.adviceWith(camelContext, WeatherAlertFeedRoute.ZONES_ROUTE_ID, route ->
            route.weaveById("fetch-weather-zone").replace().process(e -> {
                String url = e.getIn().getHeader("zoneUrl", String.class);
                if (!url.startsWith(ZONES + "WAZ")) {
                    throw new java.io.IOException("Simulated failure fetching " + url);
                }
                e.getMessage().setBody(Fixtures.weatherZone(url.substring(ZONES.length())));
            }));
        AdviceWith.adviceWith(camelContext, FireFeedRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:fetch-fires");
            route.weaveById("fetch-fires").replace().process(e -> e.getMessage().setBody(firesAnswer.get()));
        });
        AdviceWith.adviceWith(camelContext, IncidentFeedRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:fetch-incidents");
            route.weaveById("fetch-incidents").replace().process(e -> e.getMessage().setBody(incidentsAnswer.get()));
        });
        camelContext.start();
        for (String id : List.of(IssPositionRoute.ROUTE_ID, WeatherAlertFeedRoute.ROUTE_ID, FireFeedRoute.ROUTE_ID,
                IncidentFeedRoute.ROUTE_ID)) {
            camelContext.getRouteController().startRoute(id);
        }
        startedContext = camelContext;
    }

    // The containers stop before Spring closes the context, so close the Kafka
    // clients now: a producer closed after its broker has gone waits forever
    @AfterAll
    static void stopCamel() {
        if (startedContext != null) {
            startedContext.stop();
        }
    }

    @Test
    void theAppDeclaredItsTopicsWithTheirSettings() throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()))) {
            Map<ConfigResource, Config> configs = admin.describeConfigs(List.of(
                topic("weather-alerts"), topic("iss-positions"), topic("fires"), topic("incidents"),
                topic("incident-counts"))).all().get(30, TimeUnit.SECONDS);
            assertThat(configs.get(topic("weather-alerts")).get("cleanup.policy").value()).isEqualTo("compact");
            assertThat(configs.get(topic("iss-positions")).get("retention.ms").value()).isEqualTo("21600000");
            assertThat(configs.get(topic("fires")).get("retention.ms").value()).isEqualTo("259200000");
            assertThat(configs.get(topic("incidents")).get("cleanup.policy").value()).isEqualTo("compact");
            assertThat(configs.get(topic("incident-counts")).get("retention.ms").value()).isEqualTo("172800000");

            var partitions = admin.describeTopics(List.of("fires", "iss-positions", "quotes.dlq"))
                .allTopicNames().get(30, TimeUnit.SECONDS);
            assertThat(partitions.get("fires").partitions()).hasSize(3);
            assertThat(partitions.get("iss-positions").partitions()).hasSize(1);
            assertThat(partitions.get("quotes.dlq").partitions()).hasSize(1);
        }
    }

    @Test
    void anEndedWeatherAlertIsATombstoneOnTheTopicAndGoneFromTheTable() throws Exception {
        alertsAnswer.set(Fixtures.read(Fixtures.WEATHER_ALERTS));
        producer.sendBody("direct:fetch-weather-alerts", null);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
            assertThat(jdbc.queryForObject("SELECT count(*) FROM weather_alerts", Integer.class)).isEqualTo(3));

        // On Postgres: the storm's area, made from its two zones, found by bounding box
        String inSpokane = get("/api/weather-alerts.kml?bbox=-118,47.5,-117,48");
        assertThat(KmlXml.texts(KmlXml.parse(inSpokane), "Placemark", "name")).containsExactly("Winter Storm Warning");

        // The surf advisory ends
        alertsAnswer.set(Fixtures.read(Fixtures.WEATHER_ALERTS).replace("\"id\": \"" + SURF + "\"", "\"id\": \"ended\""));
        producer.sendBody("direct:fetch-weather-alerts", null);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
            assertThat(jdbc.queryForList("SELECT id FROM weather_alerts", String.class)).doesNotContain(SURF));

        // The topic, read from the start: the surf advisory's latest message is a tombstone
        Map<String, ConsumerRecord<String, String>> latest = new HashMap<>();
        readAll("weather-alerts").forEach(r -> latest.put(r.key(), r));
        assertThat(latest.get(SURF).value()).isNull();
        assertThat(latest).containsKey("ended");
    }

    @Test
    void aBatchOfFiresIsSpreadOverThePartitionsAndSaved() throws Exception {
        String today = LocalDate.now(ZoneOffset.UTC).toString();
        firesAnswer.set(Fixtures.read(Fixtures.FIRES_MODIS).replace("2026-12-18", today));
        producer.sendBody("direct:fetch-fires", null);

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
            assertThat(jdbc.queryForObject("SELECT count(*) FROM fires", Integer.class)).isEqualTo(5));
        Set<Integer> partitions = new HashSet<>();
        readAll("fires").forEach(r -> partitions.add(r.partition()));
        assertThat(partitions).as("keyed by detection, so spread out").hasSizeGreaterThan(1);

        // Postgres serves them, most intense first
        assertThat(get("/api/fires?hours=48&limit=1")).contains("\"frpMw\":1087.61");
    }

    @Test
    void theIssTrackIsRebuiltByReplayingItsTopic() throws Exception {
        for (int i = 0; i < 3; i++) {
            issAnswer.set(Fixtures.read(Fixtures.ISS_NOW).replace("\"timestamp\":1797720845",
                "\"timestamp\":" + (1797720845 + 5 * i)));
            producer.sendBody("direct:fetch-iss", null);
        }
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(track.positions()).hasSize(3));

        // As a restart would: the track is gone, and the consumer starts again
        camelContext.getRouteController().stopRoute(IssTrackRoute.ROUTE_ID);
        track.clear();
        camelContext.getRouteController().startRoute(IssTrackRoute.ROUTE_ID);

        // seekTo=BEGINNING: it reads the topic from its oldest position again
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(track.positions()).hasSize(3));
        assertThat(track.current().orElseThrow().timestamp().getEpochSecond()).isEqualTo(1797720855L);
    }

    @Test
    void incidentsAreSavedAlertedAndCountedByThreeConsumerGroups() throws Exception {
        // The fixture's incidents, as of yesterday afternoon: within the counts' 48 hours
        String yesterday = LocalDate.now(ZoneId.of("America/New_York")).minusDays(1)
            .format(DateTimeFormatter.ofPattern("M/d/yyyy"));
        incidentsAnswer.set(Fixtures.read(Fixtures.INCIDENTS_PAGE).replace("12/20/2026", yesterday));
        producer.sendBody("direct:fetch-incidents", null);

        // The persist route's group saves all six; the alert route's group, reading
        // the same messages with offsets of its own, raises two alerts
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
            assertThat(jdbc.queryForObject("SELECT count(*) FROM incidents", Integer.class)).isEqualTo(6);
            assertThat(jdbc.queryForList("SELECT reason FROM incident_alerts ORDER BY reason", String.class))
                .containsExactly("Priority Dispatch level E", "Serious call type");
        });

        // Kafka Streams counts them per town and hour, through its repartition topic,
        // and the endpoint reads its state store
        await().atMost(Duration.ofSeconds(120)).untilAsserted(() -> {
            assertThat(incidentCounts.state()).isEqualTo(KafkaStreams.State.RUNNING);
            String utica = get("/api/incident-counts?hours=48&town=UTICA");
            assertThat(utica).contains("\"count\":2", "\"count\":1");
        });
        assertThat(get("/api/incident-counts.kml?hours=48")).contains("ROME INSIDE", "YORKVILLE VILLAGE");

        // The noise complaint closes: tombstoned, deleted, and still counted
        incidentsAnswer.set(incidentsAnswer.get().replace("2026-00041000", "2026-00041009"));
        producer.sendBody("direct:fetch-incidents", null);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
            assertThat(jdbc.queryForList("SELECT sequence_no FROM incidents", String.class))
                .contains("2026-00041009").doesNotContain("2026-00041000"));
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
            assertThat(get("/api/incident-counts?hours=48&town=UTICA")).contains("\"count\":3"));
    }

    private static ConfigResource topic(String name) {
        return new ConfigResource(ConfigResource.Type.TOPIC, name);
    }

    /** Every record on the topic, from the beginning, read by a consumer of a group of its own. */
    private static List<ConsumerRecord<String, String>> readAll(String topic) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "it-reader-" + System.nanoTime());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            long quietSince = System.currentTimeMillis();
            while (System.currentTimeMillis() - quietSince < 3000) {
                var batch = consumer.poll(Duration.ofMillis(500));
                if (!batch.isEmpty()) {
                    batch.forEach(records::add);
                    quietSince = System.currentTimeMillis();
                }
            }
        }
        return records;
    }

    private String get(String path) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("status of %s: %s", path, response.body()).isEqualTo(200);
        return response.body();
    }
}
