package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.Message;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.spi.IdempotentRepository;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Tests the producer route in isolation: the timer, the HTTP call and the
 * publish step are all swapped out with AdviceWith, so we can check exactly
 * what would be sent to Kafka. The idempotent repository is the real JDBC one,
 * on the unit tests' in-memory H2.
 */
@CamelSpringBootTest
// A unique property keeps this Spring context separate from other cached ones.
@SpringBootTest(properties = "scraper.period=11111")
@UseAdviceWith
class ScrapeQuotesRouteTest {

    /** Publishing a quote by this author fails, if set; read by the advice woven into the route. */
    private static final AtomicReference<String> failToPublishAuthor = new AtomicReference<>();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private IdempotentRepository publishedQuotes;

    private MockEndpoint publish;

    @BeforeEach
    void setUp() throws Exception {
        // The Spring context (and so this CamelContext) is shared by the tests in this class
        if (!camelContext.getStatus().isStarted()) {
            String html = Fixtures.read(Fixtures.QUOTES_PAGE);
            AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
                // Trigger the route by hand instead of waiting for the timer
                route.replaceFromWith("direct:scrape");
                // Return the saved page instead of calling the real website
                route.weaveById("fetch-page").replace().setBody(route.constant(html));
                // Capture what would be published to the Kafka topic, or fail to publish it
                route.weaveById("publish-quote").replace()
                    .process(exchange -> {
                        String author = exchange.getIn().getHeader(KafkaConstants.KEY, String.class);
                        if (author.equals(failToPublishAuthor.get())) {
                            throw new IllegalStateException("Simulated Kafka failure");
                        }
                    })
                    .to("mock:publish");
            });
            camelContext.start();
            // scraper.enabled=false in tests, so start this route explicitly
            camelContext.getRouteController().startRoute(ScrapeQuotesRoute.ROUTE_ID);
        }
        // Forget earlier tests' quotes, so each test starts from an empty repository
        publishedQuotes.clear();
        failToPublishAuthor.set(null);
        MockEndpoint.resetMocks(camelContext);
        publish = camelContext.getEndpoint("mock:publish", MockEndpoint.class);
    }

    @Test
    void publishesOneJsonMessagePerQuoteKeyedByAuthor() {
        producer.sendBody("direct:scrape", null);

        assertThat(publish.getExchanges()).hasSize(3);
        Message first = publish.getExchanges().getFirst().getIn();
        assertThat(first.getHeader(KafkaConstants.KEY)).isEqualTo("Albert Einstein");
        assertThat(first.getBody(String.class))
            .contains("\"author\":\"Albert Einstein\"")
            .contains("\"tags\":[\"change\",\"deep-thoughts\",\"thinking\",\"world\"]")
            // the derived values stay out of the message
            .doesNotContain("tagsCsv")
            .doesNotContain("fingerprint");
    }

    @Test
    void quotesPublishedByAnEarlierScrapeAreNotPublishedAgain() {
        producer.sendBody("direct:scrape", null);
        producer.sendBody("direct:scrape", null);

        assertThat(publish.getExchanges()).hasSize(3);
    }

    @Test
    void aQuoteThatFailedToPublishIsTriedAgainOnTheNextScrape() {
        failToPublishAuthor.set("J.K. Rowling");
        assertThatThrownBy(() -> producer.sendBody("direct:scrape", null))
            .isInstanceOf(CamelExecutionException.class);
        assertThat(publish.getExchanges()).extracting(e -> e.getIn().getHeader(KafkaConstants.KEY))
            .containsExactly("Albert Einstein", "Steve Martin");

        // The failed quote's key was taken out of the repository again, so it goes this time
        failToPublishAuthor.set(null);
        publish.reset();
        producer.sendBody("direct:scrape", null);

        assertThat(publish.getExchanges()).extracting(e -> e.getIn().getHeader(KafkaConstants.KEY))
            .containsExactly("J.K. Rowling");
    }
}
