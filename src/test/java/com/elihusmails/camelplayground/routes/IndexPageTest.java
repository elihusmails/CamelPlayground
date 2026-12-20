package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.json.JsonMapper;

/**
 * The front page, static/index.html, served at /. It lists the app's URLs by hand,
 * so these tests keep it honest: every path in the OpenAPI document must appear
 * on it, and every link to the app must answer. Same configuration as
 * QuotesRestRouteTest, so they share a context.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class IndexPageTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    // href="/..." : links to this app, not to other sites or the compose services
    private static final Pattern APP_LINK = Pattern.compile("href=\"(/[^\"#]*)\"");

    @Value("${local.server.port}")
    private int port;

    @Test
    void isServedAtTheRoot() throws Exception {
        HttpResponse<String> response = get("/");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("text/html"));
        assertThat(response.body()).contains("<title>CamelPlayground</title>");
    }

    /** A new REST endpoint fails this test until the page describes it. */
    @Test
    void listsEveryPathInTheApi() throws Exception {
        String page = get("/").body();
        List<String> paths = JsonMapper.builder().build()
            .readTree(get("/api/openapi.json").body()).get("paths").propertyNames().stream().toList();

        assertThat(paths).isNotEmpty();
        assertThat(paths).allSatisfy(path -> assertThat(page).as("index.html lists %s", path).contains(path));
    }

    @Test
    void everyLinkToTheAppAnswers() throws Exception {
        List<String> links = new ArrayList<>();
        Matcher m = APP_LINK.matcher(get("/").body());
        while (m.find()) {
            links.add(m.group(1).replace("&amp;", "&"));
        }

        assertThat(links).contains("/api/quotes", "/api-docs.html", "/actuator/health");
        for (String link : links) {
            int status = get(link).statusCode();
            if (link.matches("/api/quotes/\\d+")) {
                // The example quote id: 404 is a fine answer when nothing is saved
                assertThat(status).as(link).isIn(200, 404);
            } else {
                assertThat(status).as(link).isEqualTo(200);
            }
        }
    }

    private HttpResponse<String> get(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
    }
}
