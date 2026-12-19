package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;

import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Calls the REST API over real HTTP: the app starts its embedded server on a random
 * port, with rows put straight into the unit tests' in-memory H2.
 * QuotesStreamingIT checks the same queries against a real Postgres.
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class QuotesRestRouteTest {

    private static final HttpClient HTTP = HttpClient.newHttpClient();
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private JdbcTemplate jdbc;

    private long einsteinId;

    @BeforeEach
    void saveSomeQuotes() {
        jdbc.update("DELETE FROM quotes");
        insert("Imagination is more important than knowledge.", "Albert Einstein",
            "imagination,knowledge", "2026-12-01 10:00:00");
        insert("Be yourself; everyone else is already taken.", "Oscar Wilde",
            "be-yourself,inspirational", "2026-12-02 10:00:00");
        insert("A room without books is like a body without a soul.", "Marcus Tullius Cicero",
            "books,simile,soul", "2026-12-03 10:00:00");
        einsteinId = jdbc.queryForObject(
            "SELECT id FROM quotes WHERE author = 'Albert Einstein'", Long.class);
    }

    @Test
    void listsQuotesNewestFirstAsJson() throws Exception {
        HttpResponse<String> response = get("/api/quotes");

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
            type -> assertThat(type).startsWith("application/json"));
        JsonNode quotes = JSON.readTree(response.body());
        assertThat(quotes.valueStream().map(q -> q.get("author").asString()))
            .containsExactly("Marcus Tullius Cicero", "Oscar Wilde", "Albert Einstein");
        JsonNode einstein = quotes.get(2);
        assertThat(einstein.get("id").asLong()).isEqualTo(einsteinId);
        assertThat(einstein.get("text").asString()).isEqualTo("Imagination is more important than knowledge.");
        assertThat(einstein.get("tags").valueStream().map(JsonNode::asString))
            .containsExactly("imagination", "knowledge");
        assertThat(einstein.get("scrapedAt").asString()).isEqualTo("2026-12-01T10:00:00");
    }

    @Test
    void filtersByWholeTagIgnoringCase() throws Exception {
        assertThat(authors("/api/quotes?tag=Soul")).containsExactly("Marcus Tullius Cicero");
        // Part of a tag is not a match
        assertThat(authors("/api/quotes?tag=sou")).isEmpty();
    }

    @Test
    void filtersByAuthorIgnoringCase() throws Exception {
        assertThat(authors("/api/quotes?author=oscar%20wilde")).containsExactly("Oscar Wilde");
    }

    @Test
    void combinesFiltersAndLimitsTheResults() throws Exception {
        assertThat(authors("/api/quotes?tag=knowledge&author=Oscar%20Wilde")).isEmpty();
        assertThat(authors("/api/quotes?limit=2")).containsExactly("Marcus Tullius Cicero", "Oscar Wilde");
    }

    @Test
    void rejectsABadLimit() throws Exception {
        HttpResponse<String> response = get("/api/quotes?limit=lots");

        assertThat(response.statusCode()).isEqualTo(400);
        assertThat(JSON.readTree(response.body()).get("error").asString())
            .isEqualTo("limit must be a whole number from 1 to 100, not 'lots'");
        assertThat(get("/api/quotes?limit=101").statusCode()).isEqualTo(400);
    }

    @Test
    void getsOneQuoteById() throws Exception {
        HttpResponse<String> response = get("/api/quotes/" + einsteinId);

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(JSON.readTree(response.body()).get("author").asString()).isEqualTo("Albert Einstein");
    }

    @Test
    void answers404ForAnUnknownIdAnd400ForABadOne() throws Exception {
        HttpResponse<String> missing = get("/api/quotes/" + (einsteinId + 1000));
        assertThat(missing.statusCode()).isEqualTo(404);
        assertThat(JSON.readTree(missing.body()).get("error").asString())
            .isEqualTo("No quote with id " + (einsteinId + 1000));

        assertThat(get("/api/quotes/abc").statusCode()).isEqualTo(400);
    }

    private void insert(String text, String author, String tags, String scrapedAt) {
        jdbc.update("INSERT INTO quotes (text, author, tags, scraped_at) VALUES (?, ?, ?, CAST(? AS TIMESTAMP))",
            text, author, tags, scrapedAt);
    }

    private java.util.List<String> authors(String path) throws Exception {
        HttpResponse<String> response = get(path);
        assertThat(response.statusCode()).as("status of %s", path).isEqualTo(200);
        return JSON.readTree(response.body()).valueStream().map(q -> q.get("author").asString()).toList();
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }
}
