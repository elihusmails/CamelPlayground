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
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import org.apache.camel.ProducerTemplate;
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

/** The fire endpoints over HTTP, with detections saved through the persist route. */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FiresRestRouteTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @BeforeEach
    void saveFires() {
        jdbc.update("DELETE FROM fires");
        save("australia", -21.0, 130.0, 1087.6, 2);
        save("california", 34.1, -118.2, 45.0, 5);
        save("fiji", -17.5, 179.5, 3.2, 10);
        save("yesterday", 10.0, 10.0, 500.0, 30);
    }

    @Test
    void listsDetectionsMostIntenseFirst() throws Exception {
        assertThat(ids("/api/fires")).containsExactly("australia", "california", "fiji");
        assertThat(ids("/api/fires?hours=48")).containsExactly("australia", "yesterday", "california", "fiji");
        assertThat(ids("/api/fires?minFrp=10")).containsExactly("australia", "california");
        assertThat(ids("/api/fires?bbox=170,-25,-170,-10")).containsExactly("fiji");
    }

    @Test
    void answersABadParameterWith400() throws Exception {
        HttpResponse<String> response = get("/api/fires?hours=100");

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(JSON.readTree(response.body()).get("error").asString())
            .isEqualTo("hours must be a whole number from 1 to 72, not '100'");
    }

    @Test
    void servesTheDetectionsAsKmlBandedByIntensity() throws Exception {
        Document kml = parse(get("/api/fires.kml").body());

        assertThat(texts(kml, "Folder", "name"))
            .containsExactly("100 MW and over (1)", "20 to 100 MW (1)", "5 to 20 MW (0)", "Under 5 MW (1)");
        var australia = elements(kml, "Placemark").getFirst();
        assertThat(text(australia, "coordinates")).isEqualTo("130.00000,-21.00000");
        assertThat(text(australia, "styleUrl")).isEqualTo("#frp-extreme");
        assertThat(text(australia, "description")).contains("1087.6 MW").contains("by day");
    }

    @Test
    void servesANetworkLinkForTheAreaInView() throws Exception {
        Document link = parse(get("/api/fires/network-link.kml?minFrp=20").body());

        assertThat(text(link, "href"))
            .isEqualTo("http://localhost:" + port + "/api/fires.kml?hours=24&limit=5000&minFrp=20.0");
        assertThat(text(link, "refreshInterval")).isEqualTo("600");
        assertThat(text(link, "viewRefreshMode")).isEqualTo("onStop");
    }

    private void save(String id, double latitude, double longitude, double frp, double hoursAgo) {
        Instant acquiredAt = Instant.now().minus(Duration.ofMinutes((long) (hoursAgo * 60))).truncatedTo(ChronoUnit.MINUTES);
        producer.sendBody("direct:fires", """
            {"id":"%s","latitude":%s,"longitude":%s,"acquiredAt":"%s","satellite":"A","instrument":"MODIS",\
            "confidence":"90","brightnessK":400,"frpMw":%s,"dayNight":"D"}"""
            .formatted(id, latitude, longitude, acquiredAt, frp));
    }

    private List<String> ids(String path) throws Exception {
        return getJson(path).valueStream().map(f -> f.get("id").asString()).toList();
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
