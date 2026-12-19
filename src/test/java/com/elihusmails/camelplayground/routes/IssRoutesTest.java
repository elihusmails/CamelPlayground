package com.elihusmails.camelplayground.routes;

import static com.elihusmails.camelplayground.geo.KmlXml.elements;
import static com.elihusmails.camelplayground.geo.KmlXml.parse;
import static com.elihusmails.camelplayground.geo.KmlXml.text;
import static com.elihusmails.camelplayground.geo.KmlXml.texts;
import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.iss.IssTrack;
import com.elihusmails.camelplayground.quotes.Fixtures;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.w3c.dom.Document;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The ISS routes together: the position route (its timer and HTTP call swapped out)
 * publishes to direct:iss-positions in unit tests, which the track route consumes,
 * and the REST endpoints then serve the track over HTTP.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "iss.period=88888")
@UseAdviceWith
class IssRoutesTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** What the fake fetch returns, or throws if it is an exception. */
    private static final AtomicReference<Object> answer = new AtomicReference<>();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private IssTrack track;

    @Autowired
    private MeterRegistry meters;

    @BeforeEach
    void setUp() throws Exception {
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, IssPositionRoute.ROUTE_ID, route -> {
                route.replaceFromWith("direct:fetch-iss");
                route.weaveById("fetch-iss-position").replace().process(exchange -> {
                    if (answer.get() instanceof Exception e) {
                        throw e;
                    }
                    exchange.getMessage().setBody(answer.get());
                });
            });
            camelContext.start();
            camelContext.getRouteController().startRoute(IssPositionRoute.ROUTE_ID);
        }
        track.clear();
    }

    @Test
    void servesTheTrackAsJson() throws Exception {
        fetch(Fixtures.read(Fixtures.ISS_NOW));
        fetch(later(5, -40.5, -13.9));

        JsonNode iss = getJson("/api/iss");
        assertThat(iss.at("/current/timestamp").asString()).isEqualTo("2026-12-19T22:54:10Z");
        assertThat(iss.at("/current/latitude").asDouble()).isEqualTo(-40.5);
        assertThat(iss.get("track").valueStream().map(p -> p.get("timestamp").asString()))
            .containsExactly("2026-12-19T22:54:05Z", "2026-12-19T22:54:10Z");
    }

    @Test
    void servesTheStationAtItsHeightAndItsTrackAsKml() throws Exception {
        fetch(Fixtures.read(Fixtures.ISS_NOW));
        fetch(later(5, -40.5, -13.9));

        HttpResponse<String> response = get("/api/iss.kml");
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("application/vnd.google-earth.kml+xml"));
        Document kml = parse(response.body());
        assertThat(texts(kml, "Placemark", "name"))
            .containsExactly("Track since 2026-12-19 22:54 UTC", "Ground track", "ISS");

        // The station: 434.58 km up, with a line down to the ground
        var station = elements(kml, "Placemark").getLast();
        assertThat(text(station, "coordinates")).isEqualTo("-13.90000,-40.50000,434582");
        assertThat(text(station, "extrude")).isEqualTo("1");
        assertThat(text(station, "description")).contains("435 km up").contains("27,534 km/h").contains("daylight");
        // The track: in space, then on the ground
        assertThat(texts(kml, "LineString", "coordinates")).containsExactly(
            "-14.15895,-40.76650,434582 -13.90000,-40.50000,434582",
            "-14.15895,-40.76650 -13.90000,-40.50000");
    }

    @Test
    void servesAnEmptyDocumentBeforeTheFirstPosition() throws Exception {
        Document kml = parse(get("/api/iss.kml").body());

        assertThat(elements(kml, "Placemark")).isEmpty();
        assertThat(getJson("/api/iss").get("current").isNull()).isTrue();
    }

    @Test
    void aFailedFetchIsCountedAndPublishesNothing() throws Exception {
        double before = meters.get("iss.fetch.failures").counter().count();
        answer.set(new java.io.IOException("Connection refused"));

        producer.sendBody("direct:fetch-iss", null);

        assertThat(meters.get("iss.fetch.failures").counter().count()).isEqualTo(before + 1);
        assertThat(track.current()).isEmpty();
    }

    @Test
    void servesANetworkLinkThatReloadsEveryFiveSeconds() throws Exception {
        HttpResponse<String> response = get("/api/iss/network-link.kml");

        assertThat(response.headers().firstValue("Content-Disposition"))
            .hasValue("attachment; filename=\"camel-playground-iss.kml\"");
        Document link = parse(response.body());
        assertThat(text(link, "href")).isEqualTo("http://localhost:" + port + "/api/iss.kml");
        assertThat(text(link, "refreshInterval")).isEqualTo("5");
        assertThat(text(link, "viewFormat")).isNull();
    }

    private void fetch(String json) {
        answer.set(json);
        producer.sendBody("direct:fetch-iss", null);
    }

    /** The saved answer, {@code seconds} later, at another position. */
    private static String later(int seconds, double latitude, double longitude) {
        return Fixtures.read(Fixtures.ISS_NOW)
            .replace("\"timestamp\":1797720845", "\"timestamp\":" + (1797720845 + seconds))
            .replace("\"latitude\":-40.766503827527", "\"latitude\":" + latitude)
            .replace("\"longitude\":-14.158953199064", "\"longitude\":" + longitude);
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
