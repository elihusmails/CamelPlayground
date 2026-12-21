package com.elihusmails.camelplayground;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.stream.Stream;

import com.elihusmails.camelplayground.earthquakes.EarthquakesConfiguration;
import com.elihusmails.camelplayground.fires.FiresConfiguration;
import com.elihusmails.camelplayground.incidents.IncidentsConfiguration;
import com.elihusmails.camelplayground.iss.IssConfiguration;
import com.elihusmails.camelplayground.quotes.QuotesConfiguration;
import com.elihusmails.camelplayground.weather.WeatherAlertsConfiguration;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The actuator endpoints over real HTTP: health with its checks, Camel's route
 * metrics, one of our own counters, and Camel's routes endpoint. Same
 * configuration as QuotesRestRouteTest, so the two share one Spring context.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private MeterRegistry meters;

    @Test
    void healthIsUpWithDetailsOfEachCheck() throws Exception {
        JsonNode health = getJson("/actuator/health");

        assertThat(health.get("status").asString()).isEqualTo("UP");
        assertThat(health.get("components").propertyNames()).contains("db", "camelHealth");
        assertThat(health.at("/components/camelHealth/status").asString()).isEqualTo("UP");
    }

    /** The probes the Dockerfile's HEALTHCHECK (readiness) and a Kubernetes liveness check call. */
    @Test
    void livenessAndReadinessProbesAreUp() throws Exception {
        assertThat(getJson("/actuator/health/liveness").get("status").asString()).isEqualTo("UP");
        assertThat(getJson("/actuator/health/readiness").get("status").asString()).isEqualTo("UP");
    }

    /**
     * Only the dead-letter counter: H2 has no INSERT ... ON CONFLICT, so a real save
     * needs Postgres. QuotesStreamingIT checks quotes.saved, .published and .duplicates.
     */
    @Test
    void countsDeadLetteredMessages() throws Exception {
        double before = count("quotes.dead.lettered");

        // Unit tests consume from direct:quotes, and dead letters go to mock:dead-letter
        producer.sendBody("direct:quotes", "not JSON");

        assertThat(count("quotes.dead.lettered")).isEqualTo(before + 1);
        // The route incremented the counter registered at startup, not a second one
        assertThat(meters.find("quotes.dead.lettered").counters()).hasSize(1);
    }

    @Test
    void everyCounterExistsFromStartup() throws Exception {
        // So Prometheus sees each one at 0 before its first increment
        for (String counter : Stream.of(QuotesConfiguration.COUNTERS, EarthquakesConfiguration.COUNTERS,
                IssConfiguration.COUNTERS, WeatherAlertsConfiguration.COUNTERS, FiresConfiguration.COUNTERS,
                IncidentsConfiguration.COUNTERS)
                .flatMap(List::stream).toList()) {
            assertThat(get("/actuator/metrics/" + counter).statusCode()).as(counter).isEqualTo(200);
        }
    }

    @Test
    void camelPublishesRouteMetrics() throws Exception {
        JsonNode names = getJson("/actuator/metrics").get("names");

        assertThat(names.valueStream().map(JsonNode::asString))
            .anyMatch(name -> name.startsWith("camel.exchanges"))
            .anyMatch(name -> name.startsWith("camel.route"));
    }

    @Test
    void listsCamelRoutes() throws Exception {
        JsonNode routes = getJson("/actuator/camelroutes");

        assertThat(routes.valueStream().map(route -> route.get("id").asString()))
            .contains("scrape-quotes", "persist-quote", "quote-dead-letter", "find-quotes", "get-quote",
                "earthquake-feed", "persist-earthquake", "earthquake-dead-letter", "find-earthquakes",
                "earthquakes-kml", "earthquake-network-link",
                "iss-position", "iss-track", "iss-json", "iss-kml", "iss-network-link",
                "weather-alert-feed", "weather-alert-zones", "persist-weather-alert", "weather-alert-dead-letter",
                "find-weather-alerts", "weather-alerts-kml", "weather-alert-network-link",
                "fire-feed", "persist-fire", "purge-fires", "fire-dead-letter", "find-fires", "fires-kml",
                "fire-network-link", "incident-feed", "persist-incident", "incident-alert", "incident-dead-letter",
                "incident-alert-dead-letter", "find-incidents", "incidents-kml", "incident-network-link",
                "find-incident-alerts", "incident-alerts-kml", "incident-alert-network-link",
                "find-incident-counts", "incident-counts-kml", "incident-count-network-link",
                "all-network-links", "rest-openapi")
            .noneMatch(id -> id.startsWith("route")); // no generated ids left
    }

    /** The value of a counter, 0 if nothing has counted it yet. */
    private double count(String counter) throws Exception {
        HttpResponse<String> response = get("/actuator/metrics/" + counter);
        if (response.statusCode() == 404) {
            return 0;
        }
        return JSON.readTree(response.body()).at("/measurements/0/value").asDouble();
    }

    private JsonNode getJson(String path) throws Exception {
        HttpResponse<String> response = get(path);
        assertThat(response.statusCode()).as("status of %s: %s", path, response.body()).isEqualTo(200);
        return JSON.readTree(response.body());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
    }
}
