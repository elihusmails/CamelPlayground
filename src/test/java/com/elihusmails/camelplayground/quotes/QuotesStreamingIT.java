package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.elihusmails.camelplayground.ComposeImages;
import com.elihusmails.camelplayground.routes.PersistQuoteRoute;
import com.elihusmails.camelplayground.routes.ScrapeQuotesRoute;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.builder.NotifyBuilder;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * End to end against a real Kafka broker and a real Postgres, both started in
 * Docker by Testcontainers. Only the timer and the website are faked; parsing,
 * JSON over Kafka, the consumer route, camel-sql, the idempotent repository,
 * schema.sql and the REST API (over HTTP, on a random port) all run for real.
 * Runs in the failsafe phase of `mvn verify` (class name ends in IT).
 */
@CamelSpringBootTest
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
    "scraper.period=33333",
    "kafka-topics.declare=true", // as the app does, so topics get their declared partitions
    // Undo the unit-test direct: endpoints so messages really go through Kafka
    "quotes.publish-uri=kafka:${quotes.topic}",
    // Same commit settings as application.yml, with a group id of its own
    "quotes.consume-uri=kafka:${quotes.topic}?groupId=it&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
})
@UseAdviceWith
@Testcontainers
class QuotesStreamingIT {

    @Container
    @ServiceConnection // points spring.datasource at this container, replacing H2
    static PostgreSQLContainer postgres = new PostgreSQLContainer(ComposeImages.of("postgres"));

    @Container
    static KafkaContainer kafka = new KafkaContainer(ComposeImages.of("kafka"));

    // @ServiceConnection only knows Spring Kafka's properties, so tell Camel by hand
    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
    }

    @Value("${local.server.port}")
    private int port;

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private MeterRegistry meters;

    @Test
    void scrapedQuotesFlowThroughKafkaAndAreSavedOnceEach() throws Exception {
        AtomicInteger published = new AtomicInteger();
        AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:scrape");
            // The saved two-page site: 3 quotes on page 1, 2 on page 2
            route.weaveById("fetch-page").replace().process(exchange -> exchange.getMessage().setBody(
                Fixtures.pageAt(exchange.getVariable(ScrapeQuotesRoute.PAGE, String.class))));
            route.weaveById("publish-quote").before().process(exchange -> published.incrementAndGet());
        });

        // The consumer is asynchronous, so wait until it has handled all 5 messages
        // before looking at the table.
        NotifyBuilder consumed = new NotifyBuilder(camelContext)
            .fromRoute(PersistQuoteRoute.ROUTE_ID).whenDone(5).create();

        camelContext.start();
        camelContext.getRouteController().startRoute(ScrapeQuotesRoute.ROUTE_ID);

        // Scrape the same page twice: the idempotent consumer in the scrape route
        // must publish each quote only once
        producer.sendBody("direct:scrape", null);
        producer.sendBody("direct:scrape", null);
        assertThat(published).as("quotes published to Kafka").hasValue(5);

        assertThat(consumed.matches(60, TimeUnit.SECONDS))
            .as("all 5 messages consumed from Kafka").isTrue();

        List<Map<String, Object>> rows =
            jdbc.queryForList("SELECT author, tags FROM quotes ORDER BY author");
        assertThat(rows).hasSize(5);
        assertThat(rows.getFirst())
            .containsEntry("author", "Albert Einstein")
            .containsEntry("tags", "change,deep-thoughts,thinking,world");
        assertThat(jdbc.queryForObject(
            "SELECT text FROM quotes WHERE author = 'Steve Martin'", String.class))
            .isEqualTo("A day without sunshine is like, you know, night.");
        // The repository in Postgres remembers all three for the next scrape, and restarts
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM CAMEL_MESSAGEPROCESSED WHERE processorName = 'published-quotes'",
            Integer.class)).isEqualTo(5);

        // The counters behind /actuator/metrics and /actuator/prometheus
        assertThat(meters.get("quotes.published").counter().count()).isEqualTo(5);
        assertThat(meters.get("quotes.duplicates").counter().count()).isEqualTo(5);
        assertThat(meters.get("quotes.saved").counter().count()).isEqualTo(5);
        assertThat(meters.get("quotes.pages.scraped").counter().count()).isEqualTo(4);

        // The REST API's queries, on Postgres this time (QuotesRestRouteTest uses H2)
        JsonNode world = getJson("/api/quotes?tag=world&author=albert%20einstein");
        assertThat(world.size()).isEqualTo(1);
        long id = world.get(0).get("id").asLong();
        assertThat(getJson("/api/quotes/" + id).get("tags").valueStream().map(JsonNode::asString))
            .containsExactly("change", "deep-thoughts", "thinking", "world");
        assertThat(getJson("/api/quotes").size()).isEqualTo(5);
    }

    private JsonNode getJson(String path) throws Exception {
        HttpResponse<String> response = HttpClient.newHttpClient().send(
            HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
            HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as("status of %s", path).isEqualTo(200);
        return JsonMapper.builder().build().readTree(response.body());
    }
}
