package com.elihusmails.camelplayground.earthquakes;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.elihusmails.camelplayground.ComposeImages;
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
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * The earthquakes pipeline end to end on a real Kafka and Postgres: the saved feed
 * (with its times moved to now) through the feed route, Kafka, the MERGE, and back
 * out of the KML endpoint. Only the timer and USGS are faked.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "earthquakes.period=77777",
    "kafka-topics.declare=true", // as the app does, so topics get their declared partitions
    // Undo the unit-test direct: endpoints so messages really go through Kafka
    "earthquakes.publish-uri=kafka:${earthquakes.topic}",
    "earthquakes.consume-uri=kafka:${earthquakes.topic}?groupId=earthquakes-it&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
    "earthquakes.dlq-uri=kafka:${earthquakes.topic}.dlq",
})
@UseAdviceWith
@Testcontainers
class EarthquakesStreamingIT {

    private static final Pattern EPOCH_MILLIS = Pattern.compile("\"(time|updated)\": (\\d+)");

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer(ComposeImages.of("postgres"));

    @Container
    static KafkaContainer kafka = new KafkaContainer(ComposeImages.of("kafka"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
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

    // The containers stop before Spring closes the context, so close the Kafka
    // clients now: a producer closed after its broker has gone waits forever
    @AfterEach
    void stopCamel() {
        camelContext.stop();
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
        producer.sendBodyAndHeader("kafka:earthquakes", """
            {"id":"ci41592288","magnitude":0.5,"time":"2026-01-01T00:00:00Z","updated":"2026-01-01T00:00:00Z",\
            "longitude":-117.2,"latitude":34.0,"tsunami":false}""", KafkaConstants.KEY, "ci41592288");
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
