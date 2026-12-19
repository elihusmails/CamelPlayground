package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.routes.ScrapeQuotesRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * End to end against a real Postgres started in Docker by Testcontainers.
 * Only the timer and the website are faked; parsing, splitting, the persist
 * route, camel-sql and schema.sql all run for real.
 * Runs in the failsafe phase of `mvn verify` (class name ends in IT).
 */
@CamelSpringBootTest
@SpringBootTest(properties = "scraper.period=33333")
@UseAdviceWith
@Testcontainers
class QuotesPersistenceIT {

    @Container
    @ServiceConnection // points spring.datasource at this container, replacing H2
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Test
    void scrapedQuotesAreSavedOnceEach() throws Exception {
        String html = Fixtures.read(Fixtures.QUOTES_PAGE);
        AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
            route.replaceFromWith("direct:scrape");
            route.weaveById("fetch-page").replace().setBody(route.constant(html));
        });
        camelContext.start();
        camelContext.getRouteController().startRoute(ScrapeQuotesRoute.ROUTE_ID);

        // Scrape the same page twice: the second run must not add duplicates
        producer.sendBody("direct:scrape", null);
        producer.sendBody("direct:scrape", null);

        List<Map<String, Object>> rows =
            jdbc.queryForList("SELECT author, tags FROM quotes ORDER BY id");
        assertThat(rows).hasSize(3);
        assertThat(rows.getFirst())
            .containsEntry("author", "Albert Einstein")
            .containsEntry("tags", "change,deep-thoughts,thinking,world");
        assertThat(jdbc.queryForObject(
            "SELECT text FROM quotes WHERE author = 'Steve Martin'", String.class))
            .isEqualTo("A day without sunshine is like, you know, night.");
    }
}
