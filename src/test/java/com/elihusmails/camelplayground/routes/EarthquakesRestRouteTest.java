package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import javax.xml.parsers.DocumentBuilderFactory;

import com.elihusmails.camelplayground.earthquakes.Earthquake;
import com.elihusmails.camelplayground.earthquakes.EarthquakeAvro;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The earthquake endpoints over real HTTP, on H2. Earthquakes are saved through the
 * persist route (direct:earthquakes in unit tests), with times relative to now.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class EarthquakesRestRouteTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String KML_NS = "http://www.opengis.net/kml/2.2";

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private EarthquakeAvro avro;

    @BeforeEach
    void saveSomeEarthquakes() {
        jdbc.update("DELETE FROM earthquakes");
        save("la", 4.8, -117.6, 34.1, 1.0, "5 km N of Fish & Game, CA", false);
        save("nomag", null, 10.0, 10.0, 1.5, "Somewhere in Africa", false);
        // Either side of the antimeridian
        save("fiji", 6.3, 178.9, -17.8, 2.0, "Fiji region", true);
        save("samoa", 2.1, -172.5, -14.2, 3.0, "Samoa Islands region", false);
        save("old", 5.0, 0.0, 0.0, 30.0, "Gulf of Guinea", false);
    }

    @Test
    void listsTheLastDaysEarthquakesNewestFirst() throws Exception {
        assertThat(ids("/api/earthquakes")).containsExactly("la", "nomag", "fiji", "samoa");
        assertThat(ids("/api/earthquakes?hours=48")).containsExactly("la", "nomag", "fiji", "samoa", "old");

        JsonNode la = getJson("/api/earthquakes?limit=1").get(0);
        assertThat(la.get("magnitude").asDouble()).isEqualTo(4.8);
        assertThat(la.get("longitude").asDouble()).isEqualTo(-117.6);
        assertThat(la.get("time").asString()).endsWith("Z");
    }

    @Test
    void filtersByAreaIncludingAcrossTheAntimeridian() throws Exception {
        assertThat(ids("/api/earthquakes?bbox=-125,32,-114,42")).containsExactly("la");
        // 170 E across 180 to 170 W
        assertThat(ids("/api/earthquakes?bbox=170,-25,-170,-10")).containsExactly("fiji", "samoa");
    }

    @Test
    void filtersByMagnitudeLeavingOutThoseNotKnownYet() throws Exception {
        assertThat(ids("/api/earthquakes?minMagnitude=4.5")).containsExactly("la", "fiji");
    }

    @Test
    void rejectsABadBoundingBox() throws Exception {
        HttpResponse<String> response = get("/api/earthquakes?bbox=1,2,3");

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(JSON.readTree(response.body()).get("error").asString())
            .isEqualTo("bbox must be west,south,east,north, not '1,2,3'");
    }

    @Test
    void servesKmlWithAFolderPerMagnitudeBand() throws Exception {
        HttpResponse<String> response = get("/api/earthquakes.kml");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type"))
            .hasValueSatisfying(type -> assertThat(type).startsWith("application/vnd.google-earth.kml+xml"));
        Document kml = parse(response.body());

        assertThat(texts(kml, "Folder", "name")).containsExactly("M 6 and over (1)", "M 4.5 to 6 (1)",
            "M 2.5 to 4.5 (0)", "Under M 2.5 (1)", "Magnitude not known yet (1)");
        assertThat(kml.getElementsByTagNameNS(KML_NS, "Style").getLength()).isEqualTo(5);
        assertThat(texts(kml, "Placemark", "name")).containsExactly("M 6.3", "M 4.8", "M 2.1", "M ?");
    }

    @Test
    void eachPlacemarkHasItsPositionTimeAndADescription() throws Exception {
        Element la = placemarks(parse(get("/api/earthquakes.kml?bbox=-125,32,-114,42").body())).getFirst();

        assertThat(child(la, "coordinates")).isEqualTo("-117.60000,34.10000");
        assertThat(child(la, "styleUrl")).isEqualTo("#magnitude-strong");
        assertThat(Instant.parse(child(la, "when"))).isBefore(Instant.now());
        // HTML for Google Earth's balloon, with the place's & escaped for HTML
        assertThat(child(la, "description"))
            .startsWith("<b>M 4.8 ml</b> 5 km N of Fish &amp; Game, CA<br/>")
            .contains("km deep");
    }

    @Test
    void answersABadParameterOnTheKmlEndpointWithText() throws Exception {
        HttpResponse<String> response = get("/api/earthquakes.kml?hours=lots");

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(response.body()).isEqualTo("hours must be a whole number from 1 to 720, not 'lots'");
    }

    @Test
    void servesANetworkLinkBackToThisServersKml() throws Exception {
        HttpResponse<String> response = get("/api/earthquakes/network-link.kml?minMagnitude=2.5");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Disposition")).hasValue(
            "attachment; filename=\"camel-playground-earthquakes.kml\"");
        Document link = parse(response.body());
        String href = text(link, "href");
        assertThat(href).isEqualTo("http://localhost:" + port + "/api/earthquakes.kml?hours=24&limit=500&minMagnitude=2.5");
        assertThat(text(link, "viewRefreshMode")).isEqualTo("onStop");
        assertThat(text(link, "viewFormat")).isEqualTo("bbox=[bboxWest],[bboxSouth],[bboxEast],[bboxNorth]");

        // What Google Earth then asks for, for a view of the South Pacific
        HttpResponse<String> view = get(href.substring(href.indexOf("/api")) + "&bbox=170,-25,-170,-10");
        assertThat(texts(parse(view.body()), "Placemark", "name")).containsExactly("M 6.3");
    }

    private void save(String id, Double magnitude, double longitude, double latitude, double hoursAgo,
                      String place, boolean tsunami) {
        Instant time = Instant.now().minus(Duration.ofMinutes((long) (hoursAgo * 60)));
        producer.sendBody("direct:earthquakes", avro.serialize(new Earthquake(id, magnitude, "ml", place, time, time,
            longitude, latitude, 10.0, "reviewed", "earthquake", "https://earthquake.usgs.gov/earthquakes/eventpage/" + id,
            null, tsunami, null)));
    }

    private List<String> ids(String path) throws Exception {
        return getJson(path).valueStream().map(q -> q.get("id").asString()).toList();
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

    private static Document parse(String xml) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        return factory.newDocumentBuilder().parse(new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)));
    }

    private static List<Element> placemarks(Document kml) {
        List<Element> placemarks = new ArrayList<>();
        NodeList nodes = kml.getElementsByTagNameNS(KML_NS, "Placemark");
        for (int i = 0; i < nodes.getLength(); i++) {
            placemarks.add((Element) nodes.item(i));
        }
        return placemarks;
    }

    /** The text of each {@code child} element directly inside each {@code parent} element. */
    private static List<String> texts(Document kml, String parent, String child) {
        List<String> texts = new ArrayList<>();
        NodeList parents = kml.getElementsByTagNameNS(KML_NS, parent);
        for (int i = 0; i < parents.getLength(); i++) {
            for (org.w3c.dom.Node n = parents.item(i).getFirstChild(); n != null; n = n.getNextSibling()) {
                if (n instanceof Element e && e.getLocalName().equals(child)) {
                    texts.add(e.getTextContent());
                }
            }
        }
        return texts;
    }

    private static String text(Document kml, String element) {
        return kml.getElementsByTagNameNS(KML_NS, element).item(0).getTextContent();
    }

    private static String child(Element parent, String element) {
        return parent.getElementsByTagNameNS(KML_NS, element).item(0).getTextContent();
    }
}
