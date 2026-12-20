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

import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.w3c.dom.Document;
import org.w3c.dom.Element;

@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class NetworkLinkRouteTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Value("${local.server.port}")
    private int port;

    @Test
    void linksEveryLayerWithItsOwnRefresh() throws Exception {
        HttpResponse<String> response = get("/api/network-link.kml");
        assertThat(response.headers().firstValue("Content-Disposition"))
            .hasValue("attachment; filename=\"camel-playground.kml\"");
        Document kml = parse(response.body());

        assertThat(texts(kml, "NetworkLink", "name"))
            .containsExactly("USGS earthquakes", "NWS weather alerts", "NASA FIRMS fires", "International Space Station",
                "Oneida County 911 incidents", "Oneida County incident alerts",
                "Oneida County incidents per town per hour");
        assertThat(elements(kml, "Link")).extracting(link -> text(link, "refreshInterval"))
            .containsExactly("60", "60", "600", "5", "60", "60", "60");

        // Each link leads to a KML document that this server serves
        for (Element link : elements(kml, "Link")) {
            String href = text(link, "href");
            assertThat(href).startsWith("http://localhost:" + port + "/api/");
            HttpResponse<String> layer = get(href.substring(href.indexOf("/api/")));
            assertThat(layer.statusCode()).as(href).isEqualTo(200);
            assertThat(elements(parse(layer.body()), "Document")).as(href).hasSize(1);
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
    }
}
