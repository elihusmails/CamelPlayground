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
 * The incident, incident alert and incident count endpoints over HTTP. Incidents are
 * sent to both consumers' routes (direct:incidents and direct:incident-alerts in unit
 * tests), as Kafka would to their two consumer groups. Kafka Streams is off in unit
 * tests, so there are no counts (IncidentCountsTopologyTest counts them); the
 * endpoints answer all the same.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class IncidentsRestRoutesTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void saveIncidents() {
        jdbc.update("DELETE FROM incidents");
        jdbc.update("DELETE FROM incident_alerts");
        save("arrest", "2026-12-20T21:35:00Z", "09E01-CARDIAC ARREST", "UTICA", "MEDICAL", 43.0841, -75.2312);
        save("fire", "2026-12-20T21:22:00Z", "STRUCTURE FIRE", "ROME INSIDE", "FIRE", 43.2128, -75.4557);
        save("noise", "2026-12-20T21:31:00Z", "NOISE COMPLAINT", "UTICA", "POLICE", 43.1009, -75.2327);
        // The fire is out: its incident is gone, and its alert closed
        producer.sendBodyAndHeader("direct:incidents", null, KafkaConstants.KEY, "fire");
        producer.sendBodyAndHeader("direct:incident-alerts", null, KafkaConstants.KEY, "fire");
    }

    @Test
    void listsOpenIncidentsNewestFirst() throws Exception {
        assertThat(ids("/api/incidents")).containsExactly("arrest", "noise");
        assertThat(ids("/api/incidents?category=police")).containsExactly("noise");
        assertThat(ids("/api/incidents?limit=1")).containsExactly("arrest");
        // A view of Utica's east side
        assertThat(ids("/api/incidents?bbox=-75.24,43.08,-75.22,43.09")).containsExactly("arrest");

        JsonNode arrest = getJson("/api/incidents").get(0);
        assertThat(arrest.get("town").asString()).isEqualTo("UTICA");
        assertThat(arrest.get("createdAt").asString()).isEqualTo("2026-12-20T21:35:00Z");
    }

    @Test
    void servesIncidentsAsKmlInAFolderPerCategory() throws Exception {
        Document kml = parse(get("/api/incidents.kml").body());

        assertThat(texts(kml, "Folder", "name")).containsExactly("Police (1)", "Fire (0)", "Medical (1)", "Other (0)");
        var arrest = elements(kml, "Placemark").get(1);
        assertThat(text(arrest, "name")).isEqualTo("09E01-CARDIAC ARREST");
        assertThat(text(arrest, "styleUrl")).isEqualTo("#incident-medical");
        assertThat(text(arrest, "when")).isEqualTo("2026-12-20T21:35:00Z");
        assertThat(text(arrest, "coordinates")).isEqualTo("-75.23120,43.08410");
        assertThat(text(arrest, "description")).contains("2026-12-20 4:35 PM EST");
    }

    @Test
    void listsAlertsRaisedInTheLastHoursOpenOrClosed() throws Exception {
        List<JsonNode> alerts = getJson("/api/incident-alerts").valueStream().toList();

        assertThat(alerts).extracting(a -> a.at("/incident/id").asString()).containsExactlyInAnyOrder("arrest", "fire");
        JsonNode fire = alerts.stream().filter(a -> a.at("/incident/id").asString().equals("fire")).findFirst()
            .orElseThrow();
        assertThat(fire.get("reason").asString()).isEqualTo("Serious call type");
        assertThat(fire.get("endedAt").isNull()).isFalse();
        assertThat(ids("/api/incident-alerts?bbox=-75.24,43.08,-75.22,43.09", "/incident/id"))
            .containsExactly("arrest");
    }

    @Test
    void servesAlertsAsKmlOpenAndClosed() throws Exception {
        Document kml = parse(get("/api/incident-alerts.kml").body());

        assertThat(texts(kml, "Folder", "name")).containsExactly("Open (1)", "Closed since (1)");
        assertThat(texts(kml, "Placemark", "name")).containsExactly("09E01-CARDIAC ARREST", "STRUCTURE FIRE");
        assertThat(text(elements(kml, "Placemark").getFirst(), "description"))
            .contains("Priority Dispatch level E");
    }

    @Test
    void servesNoCountsWhileKafkaStreamsIsOff() throws Exception {
        assertThat(getJson("/api/incident-counts?hours=3&town=utica").size()).isZero();
        Document kml = parse(get("/api/incident-counts.kml").body());
        assertThat(elements(kml, "Placemark")).isEmpty();
    }

    @Test
    void answersBadParametersWith400() throws Exception {
        assertBadRequest("/api/incidents?category=ARSON", "category must be POLICE, FIRE, MEDICAL or OTHER");
        assertBadRequest("/api/incident-alerts?hours=0", "hours must be a whole number from 1 to 168");
        assertBadRequest("/api/incident-counts?hours=49", "hours must be a whole number from 1 to 48");
        assertThat(get("/api/incident-counts.kml?hours=x").body()).startsWith("hours must be");
    }

    @Test
    void servesANetworkLinkForEachLayer() throws Exception {
        String base = "http://localhost:" + port;
        Document incidents = parse(get("/api/incidents/network-link.kml?category=FIRE").body());
        assertThat(text(incidents, "href")).isEqualTo(base + "/api/incidents.kml?limit=500&category=FIRE");
        assertThat(text(incidents, "viewFormat")).isEqualTo("bbox=[bboxWest],[bboxSouth],[bboxEast],[bboxNorth]");

        Document alerts = parse(get("/api/incident-alerts/network-link.kml").body());
        assertThat(text(alerts, "href")).startsWith(base + "/api/incident-alerts.kml?");
        assertThat(text(alerts, "refreshInterval")).isEqualTo("60");

        Document counts = parse(get("/api/incident-counts/network-link.kml?hours=6").body());
        assertThat(text(counts, "href")).isEqualTo(base + "/api/incident-counts.kml?hours=6");
        assertThat(elements(counts, "viewFormat")).as("the whole county, not the view").isEmpty();
    }

    private void save(String id, String createdAt, String type, String town, String category,
                      double latitude, double longitude) {
        String json = """
            {"id":"%s","sequenceNo":"2026-%s","createdAt":"%s","status":"In Progress","type":"%s",\
            "agencies":"Some Agency","location":"MAIN ST, %s","town":"%s","category":"%s",\
            "latitude":%s,"longitude":%s}""".formatted(id, id, createdAt, type, town, town, category,
            latitude, longitude);
        producer.sendBodyAndHeader("direct:incidents", json, KafkaConstants.KEY, id);
        producer.sendBodyAndHeader("direct:incident-alerts", json, KafkaConstants.KEY, id);
    }

    private void assertBadRequest(String path, String message) throws Exception {
        HttpResponse<String> response = get(path);
        assertThat(response.statusCode()).as(path).isEqualTo(400);
        assertThat(JSON.readTree(response.body()).get("error").asString()).as(path).startsWith(message);
    }

    private List<String> ids(String path) throws Exception {
        return ids(path, "/id");
    }

    private List<String> ids(String path, String pointer) throws Exception {
        return getJson(path).valueStream().map(a -> a.at(pointer).asString()).toList();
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
