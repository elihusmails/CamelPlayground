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
 * Tests the consumer route's wiring without Kafka or a database: messages are
 * sent straight to direct:quotes (see src/test/resources/config/application.yml)
 * and the SQL step is replaced with a mock, so we only check what reaches it.
 * QuotesStreamingIT covers the real Kafka topic and the real insert.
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
    void turnsJsonIntoANormalizedQuoteForTheSqlInsert() throws Exception {
        AdviceWith.adviceWith(camelContext, PersistQuoteRoute.ROUTE_ID,
            route -> route.weaveById("insert-quote").replace().to("mock:sql"));
        camelContext.start();

        MockEndpoint sql = camelContext.getEndpoint("mock:sql", MockEndpoint.class);
        sql.expectedBodiesReceived(
            new Quote("Simple is better.", "Someone", List.of("advice", "life")));

        // What the scrape route would have put on the topic, with untidy fields
        producer.sendBody("direct:quotes", """
            {"text": "  Simple   is better. ", "author": "Someone",
             "tags": ["Life", "advice", "life"]}
            """);

        sql.assertIsSatisfied();
    }
}
