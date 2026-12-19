package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.apache.camel.CamelContext;
import org.apache.camel.Message;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Tests the producer route in isolation: the timer, the HTTP call and the
 * publish step are all swapped out with AdviceWith, so we can check exactly
 * what would be sent to Kafka.
 */
@CamelSpringBootTest
// A unique property keeps this Spring context separate from other cached ones.
@SpringBootTest(properties = "scraper.period=11111")
@UseAdviceWith
class ScrapeQuotesRouteTest {

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Test
    void publishesOneJsonMessagePerQuoteKeyedByAuthor() throws Exception {
        String html = Fixtures.read(Fixtures.QUOTES_PAGE);

        AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
            // Trigger the route by hand instead of waiting for the timer
            route.replaceFromWith("direct:scrape");
            // Return the saved page instead of calling the real website
            route.weaveById("fetch-page").replace().setBody(route.constant(html));
            // Capture what would be published to the Kafka topic
            route.weaveById("publish-quote").replace().to("mock:publish");
        });
        camelContext.start();
        // scraper.enabled=false in tests, so start this route explicitly
        camelContext.getRouteController().startRoute(ScrapeQuotesRoute.ROUTE_ID);

        MockEndpoint publish = camelContext.getEndpoint("mock:publish", MockEndpoint.class);
        publish.expectedMessageCount(3);

        producer.sendBody("direct:scrape", null);

        publish.assertIsSatisfied();
        Message first = publish.getExchanges().getFirst().getIn();
        assertThat(first.getHeader(KafkaConstants.KEY)).isEqualTo("Albert Einstein");
        assertThat(first.getBody(String.class))
            .contains("\"author\":\"Albert Einstein\"")
            .contains("\"tags\":[\"change\",\"deep-thoughts\",\"thinking\",\"world\"]")
            // the derived column value stays out of the message
            .doesNotContain("tagsCsv");
    }
}
