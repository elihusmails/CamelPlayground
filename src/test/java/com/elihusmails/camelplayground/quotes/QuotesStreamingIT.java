package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.elihusmails.camelplayground.routes.PersistQuoteRoute;
import com.elihusmails.camelplayground.routes.ScrapeQuotesRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.builder.NotifyBuilder;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * End to end against a real Kafka broker and a real Postgres, both started in
 * Docker by Testcontainers. Only the timer and the website are faked; parsing,
 * JSON over Kafka, the consumer route, camel-sql, the idempotent repository and
 * schema.sql all run for real.
 * Runs in the failsafe phase of `mvn verify` (class name ends in IT).
 */
@CamelSpringBootTest
@SpringBootTest(properties = {
    "scraper.period=33333",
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
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    // @ServiceConnection only knows Spring Kafka's properties, so tell Camel by hand
    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
    }

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Test
    void scrapedQuotesFlowThroughKafkaAndAreSavedOnceEach() throws Exception {
        String html = Fixtures.read(Fixtures.QUOTES_PAGE);
        AtomicInteger published = new AtomicInteger();
        AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:scrape");
            route.weaveById("fetch-page").replace().setBody(route.constant(html));
            route.weaveById("publish-quote").before().process(exchange -> published.incrementAndGet());
        });

        // The consumer is asynchronous, so wait until it has handled all 3 messages
        // before looking at the table.
        NotifyBuilder consumed = new NotifyBuilder(camelContext)
            .fromRoute(PersistQuoteRoute.ROUTE_ID).whenDone(3).create();

        camelContext.start();
        camelContext.getRouteController().startRoute(ScrapeQuotesRoute.ROUTE_ID);

        // Scrape the same page twice: the idempotent consumer in the scrape route
        // must publish each quote only once
        producer.sendBody("direct:scrape", null);
        producer.sendBody("direct:scrape", null);
        assertThat(published).as("quotes published to Kafka").hasValue(3);

        assertThat(consumed.matches(60, TimeUnit.SECONDS))
            .as("all 3 messages consumed from Kafka").isTrue();

        List<Map<String, Object>> rows =
            jdbc.queryForList("SELECT author, tags FROM quotes ORDER BY author");
        assertThat(rows).hasSize(3);
        assertThat(rows.getFirst())
            .containsEntry("author", "Albert Einstein")
            .containsEntry("tags", "change,deep-thoughts,thinking,world");
        assertThat(jdbc.queryForObject(
            "SELECT text FROM quotes WHERE author = 'Steve Martin'", String.class))
            .isEqualTo("A day without sunshine is like, you know, night.");
        // The repository in Postgres remembers all three for the next scrape, and restarts
        assertThat(jdbc.queryForObject(
            "SELECT count(*) FROM CAMEL_MESSAGEPROCESSED WHERE processorName = 'published-quotes'",
            Integer.class)).isEqualTo(3);
    }
}
