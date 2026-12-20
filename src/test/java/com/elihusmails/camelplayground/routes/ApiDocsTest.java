package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The OpenAPI document Camel generates from the REST DSL, and the Swagger UI page
 * that shows it, at /api-docs.html or by redirect from /swagger-ui.html. Same
 * configuration as QuotesRestRouteTest, so they share a context.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ApiDocsTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();

    @Value("${local.server.port}")
    private int port;

    @Test
    void describesTheApiAsOpenApi() throws Exception {
        HttpResponse<String> response = get("/api/openapi.json");
        assertThat(response.statusCode()).isEqualTo(200);
        JsonNode api = JsonMapper.builder().build().readTree(response.body());

        assertThat(api.get("openapi").asString()).startsWith("3.");
        assertThat(api.at("/info/title").asString()).isEqualTo("CamelPlayground");

        JsonNode list = api.at("/paths/~1api~1quotes/get");
        assertThat(list.get("parameters").valueStream().map(p -> p.get("name").asString()))
            .containsExactly("tag", "author", "limit");
        assertThat(list.get("responses").propertyNames()).contains("200", "400");

        JsonNode one = api.at("/paths/~1api~1quotes~1{id}/get");
        assertThat(one.get("responses").propertyNames()).contains("200", "400", "404");

        // The response type, worked out from the StoredQuote record
        assertThat(api.at("/components/schemas/StoredQuote/properties").propertyNames())
            .contains("id", "text", "author", "tags", "scrapedAt");
    }

    /**
     * Swagger UI sends its requests to the document's server. If that is anywhere but
     * where the page was loaded from (it was http://0.0.0.0), the browser blocks them as
     * cross-origin. An empty server URL is relative (OpenAPI allows that): Swagger UI
     * resolves it against the document's own address, so it calls the host it came from.
     */
    @Test
    void givesARelativeServerSoRequestsGoWhereTheDocumentCameFrom() throws Exception {
        JsonNode api = JsonMapper.builder().build().readTree(get("/api/openapi.json").body());

        assertThat(api.get("servers")).hasSize(1);
        assertThat(api.at("/servers/0/url").isString()).isTrue();
        assertThat(api.at("/servers/0/url").asString()).isEmpty();
    }

    @Test
    void behindAProxyGivesTheProxysAddress() throws Exception {
        HttpResponse<String> response = HTTP.send(HttpRequest.newBuilder(
                URI.create("http://localhost:" + port + "/api/openapi.json"))
            .header("X-Forwarded-Host", "playground.example.com")
            .header("X-Forwarded-Proto", "https")
            .build(), HttpResponse.BodyHandlers.ofString());
        JsonNode api = JsonMapper.builder().build().readTree(response.body());

        assertThat(api.at("/servers/0/url").asString()).isEqualTo("https://playground.example.com");
    }

    @Test
    void servesSwaggerUiPointingAtTheDocument() throws Exception {
        HttpResponse<String> page = get("/api-docs.html");
        assertThat(page.statusCode()).isEqualTo(200);
        assertThat(page.body()).contains("url: \"/api/openapi.json\"");

        // The page's scripts and styles, from the webjar without a version in the URL
        assertThat(get("/webjars/swagger-ui/swagger-ui-bundle.js").statusCode()).isEqualTo(200);
        assertThat(get("/webjars/swagger-ui/swagger-ui.css").statusCode()).isEqualTo(200);
    }

    @Test
    void swaggerUiHtmlRedirectsToThePage() throws Exception {
        // The client does not follow redirects, so this is the redirect itself
        HttpResponse<String> redirect = get("/swagger-ui.html");

        assertThat(redirect.statusCode()).isEqualTo(302);
        assertThat(redirect.headers().firstValue("Location")).hasValueSatisfying(
            location -> assertThat(location).endsWith("/api-docs.html"));
    }

    private HttpResponse<String> get(String path) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
    }
}
