package com.elihusmails.camelplayground.routes;

import java.util.List;

import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Tests the save route's wiring without a database: the SQL step is replaced
 * with a mock so we only check what reaches it.
 * QuotesPersistenceIT covers the real insert against Postgres.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "scraper.period=22222")
@UseAdviceWith
class PersistQuoteRouteTest {

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Test
    void passesEachQuoteToTheSqlInsert() throws Exception {
        AdviceWith.adviceWith(camelContext, PersistQuoteRoute.ROUTE_ID,
            route -> route.weaveById("insert-quote").replace().to("mock:sql"));
        camelContext.start();

        Quote quote = new Quote("Simple is better.", "Someone", List.of("advice"));
        MockEndpoint sql = camelContext.getEndpoint("mock:sql", MockEndpoint.class);
        sql.expectedBodiesReceived(quote);

        producer.sendBody(PersistQuoteRoute.ENDPOINT, quote);

        sql.assertIsSatisfied();
    }
}
