package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import com.elihusmails.camelplayground.quotes.Fixtures;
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
 * Tests the fetch/parse route in isolation: the timer, the HTTP call and the
 * persist hand-off are all swapped out with AdviceWith.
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
    void sendsOneMessagePerQuoteToThePersistRoute() throws Exception {
        String html = Fixtures.read(Fixtures.QUOTES_PAGE);

        AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
            // Trigger the route by hand instead of waiting for the timer
            route.replaceFromWith("direct:scrape");
            // Return the saved page instead of calling the real website
            route.weaveById("fetch-page").replace().setBody(route.constant(html));
            // Capture what would be handed to the persist route
            route.weaveByToUri(PersistQuoteRoute.ENDPOINT).replace().to("mock:persist");
        });
        camelContext.start();
        // scraper.enabled=false in tests, so start this route explicitly
        camelContext.getRouteController().startRoute(ScrapeQuotesRoute.ROUTE_ID);

        MockEndpoint persist = camelContext.getEndpoint("mock:persist", MockEndpoint.class);
        persist.expectedMessageCount(3);
        persist.allMessages().body().isInstanceOf(Quote.class);

        producer.sendBody("direct:scrape", null);

        persist.assertIsSatisfied();
        Quote first = persist.getExchanges().getFirst().getIn().getBody(Quote.class);
        assertThat(first.getAuthor()).isEqualTo("Albert Einstein");
    }
}
