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
import java.util.List;

import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.w3c.dom.Document;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The weather alert endpoints over HTTP. Alerts are saved through the persist route
 * (direct:weather-alerts in unit tests), as messages from Kafka would be.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class WeatherAlertsRestRouteTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void saveAlerts() {
        jdbc.update("DELETE FROM weather_alerts");
        save("wa", "Winter Storm Warning", "Severe", "[[-119,46],[-117,46],[-117,48],[-119,48],[-119,46]]",
            -119, 46, -117, 48);
        save("fiji", "Gale Warning", "Moderate", "[[179,-18],[179.9,-18],[179.9,-17],[179,-17],[179,-18]]",
            179, -18, 179.9, -17);
        save("fog", "Dense Fog Advisory", "Minor", null, 0, 0, 0, 0);
    }

    @Test
    void listsAlertsMostSevereFirst() throws Exception {
        assertThat(ids("/api/weather-alerts")).containsExactly("wa", "fiji", "fog");
        assertThat(ids("/api/weather-alerts?minSeverity=moderate")).containsExactly("wa", "fiji");
        assertThat(ids("/api/weather-alerts?limit=1")).containsExactly("wa");
    }

    @Test
    void findsAlertsWhoseAreaOverlapsTheView() throws Exception {
        assertThat(ids("/api/weather-alerts?bbox=-118,47.5,-116,49")).containsExactly("wa");
        // A view of the Pacific, across the antimeridian
        assertThat(ids("/api/weather-alerts?bbox=170,-25,-170,-10")).containsExactly("fiji");
        // Alerts with no area are only in the whole-globe list
        assertThat(ids("/api/weather-alerts?bbox=-10,-10,10,10")).isEmpty();
    }

    @Test
    void servesEachAlertsAreaAsGeoJson() throws Exception {
        JsonNode wa = getJson("/api/weather-alerts?bbox=-118,47.5,-116,49").get(0);

        assertThat(wa.at("/geometry/type").asString()).isEqualTo("Polygon");
        assertThat(wa.at("/geometry/coordinates/0/0/0").asDouble()).isEqualTo(-119);
        assertThat(wa.at("/bounds/north").asDouble()).isEqualTo(48);
    }

    @Test
    void answersABadSeverityWith400() throws Exception {
        HttpResponse<String> response = get("/api/weather-alerts?minSeverity=Awful");

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(JSON.readTree(response.body()).get("error").asString())
            .isEqualTo("minSeverity must be Extreme, Severe, Moderate, Minor or Unknown, not 'Awful'");
        assertThat(get("/api/weather-alerts.kml?minSeverity=Awful").body()).startsWith("minSeverity must be");
    }

    @Test
    void servesTheAreasAsKmlInAFolderPerSeverity() throws Exception {
        Document kml = parse(get("/api/weather-alerts.kml").body());

        assertThat(texts(kml, "Folder", "name"))
            .containsExactly("Extreme (0)", "Severe (1)", "Moderate (1)", "Minor (0)", "Unknown (0)");
        assertThat(texts(kml, "Placemark", "name")).containsExactly("Winter Storm Warning", "Gale Warning");
        var storm = elements(kml, "Placemark").getFirst();
        assertThat(text(storm, "styleUrl")).isEqualTo("#severity-severe");
        assertThat(text(storm, "coordinates"))
            .isEqualTo("-119.0000,46.0000 -117.0000,46.0000 -117.0000,48.0000 -119.0000,48.0000 -119.0000,46.0000");
        assertThat(text(storm, "begin")).isEqualTo("2026-12-19T21:29:00Z");
        assertThat(text(storm, "end")).isEqualTo("2026-12-21T15:00:00Z");
        assertThat(text(kml, "description")).contains("1 more have no area yet");
    }

    @Test
    void servesANetworkLinkForTheAreaInView() throws Exception {
        Document link = parse(get("/api/weather-alerts/network-link.kml?minSeverity=Severe").body());

        assertThat(text(link, "href"))
            .isEqualTo("http://localhost:" + port + "/api/weather-alerts.kml?minSeverity=Severe&limit=1000");
        assertThat(text(link, "refreshInterval")).isEqualTo("60");
        assertThat(text(link, "viewFormat")).isEqualTo("bbox=[bboxWest],[bboxSouth],[bboxEast],[bboxNorth]");
    }

    private void save(String id, String event, String severity, String ring,
                      double west, double south, double east, double north) {
        String geometry = ring == null ? "null" : "{\"type\":\"Polygon\",\"coordinates\":[" + ring + "]}";
        String bounds = ring == null ? "null"
            : "{\"west\":%s,\"south\":%s,\"east\":%s,\"north\":%s}".formatted(west, south, east, north);
        producer.sendBodyAndHeader("direct:weather-alerts", """
            {"id":"%s","event":"%s","headline":"%s issued by NWS","severity":"%s","certainty":"Likely",\
            "urgency":"Expected","areaDesc":"Somewhere","senderName":"NWS Test","sent":"2026-12-19T21:29:00Z",\
            "effective":"2026-12-19T21:29:00Z","expires":"2026-12-20T08:30:00Z","ends":"2026-12-21T15:00:00Z",\
            "messageType":"Alert","zones":[],"geometry":%s,"geometrySource":"alert","bounds":%s}"""
            .formatted(id, event, event, severity, geometry, bounds), KafkaConstants.KEY, id);
    }

    private List<String> ids(String path) throws Exception {
        return getJson(path).valueStream().map(a -> a.get("id").asString()).toList();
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
