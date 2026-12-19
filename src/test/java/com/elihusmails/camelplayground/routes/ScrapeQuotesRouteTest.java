package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Fixtures;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.Exchange;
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
    /** When true, every page links to another one, as if the site linked in a circle. */
    private static final AtomicBoolean endlessSite = new AtomicBoolean();
    /** The URLs the route asked for, in order. */
    private static final List<String> fetched = new CopyOnWriteArrayList<>();
    /** The HTTP method and body of each of those requests. */
    private static final List<String> requests = new CopyOnWriteArrayList<>();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private IdempotentRepository publishedQuotes;

    @Autowired
    private MeterRegistry meters;

    private MockEndpoint publish;

    @BeforeEach
    void setUp() throws Exception {
        // The Spring context (and so this CamelContext) is shared by the tests in this class
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, ScrapeQuotesRoute.ROUTE_ID, route -> {
                // Trigger the route by hand instead of waiting for the timer
                route.replaceFromWith("direct:scrape");
                // Return saved pages instead of calling the real website
                route.weaveById("fetch-page").replace().process(exchange -> {
                    String url = exchange.getVariable(ScrapeQuotesRoute.PAGE, String.class);
                    fetched.add(url);
                    // What camel-http would send: it must be a plain GET, every time
                    requests.add(exchange.getIn().getHeader(Exchange.HTTP_METHOD, String.class)
                        + " body=" + exchange.getIn().getBody());
                    exchange.getMessage().setBody(
                        endlessSite.get() ? Fixtures.read(Fixtures.QUOTES_PAGE) : Fixtures.pageAt(url));
                });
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
        endlessSite.set(false);
        fetched.clear();
        requests.clear();
        MockEndpoint.resetMocks(camelContext);
        publish = camelContext.getEndpoint("mock:publish", MockEndpoint.class);
    }

    @Test
    void publishesOneJsonMessagePerQuoteKeyedByAuthor() {
        producer.sendBody("direct:scrape", null);

        assertThat(publish.getExchanges()).hasSize(5);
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
    void followsNextLinksToTheLastPage() {
        double pagesBefore = pagesScraped();

        producer.sendBody("direct:scrape", null);

        assertThat(fetched).containsExactly(Fixtures.SITE_URL, Fixtures.PAGE_2_URL);
        // Page 2 too: by then the body holds page 1's quotes, which must not be sent
        assertThat(requests).containsExactly("GET body=null", "GET body=null");
        // Counted once, after the loop: 2 pages in this run
        assertThat(pagesScraped()).isEqualTo(pagesBefore + 2);
        assertThat(publish.getExchanges()).extracting(e -> e.getIn().getHeader(KafkaConstants.KEY))
            .containsExactly("Albert Einstein", "J.K. Rowling", "Steve Martin", "Marilyn Monroe", "Mark Twain");
    }

    @Test
    void stopsAtTheMostPagesAllowedIfTheSiteNeverEnds() {
        endlessSite.set(true);

        producer.sendBody("direct:scrape", null);

        // scraper.max-pages is 4 in the test config
        assertThat(fetched).hasSize(4);
        // Every "page" had the same 3 quotes, so only the first one's were new
        assertThat(publish.getExchanges()).hasSize(3);
    }

    @Test
    void quotesPublishedByAnEarlierScrapeAreNotPublishedAgain() {
        producer.sendBody("direct:scrape", null);
        producer.sendBody("direct:scrape", null);

        assertThat(publish.getExchanges()).hasSize(5);
    }

    @Test
    void aQuoteThatFailedToPublishIsTriedAgainOnTheNextScrape() {
        failToPublishAuthor.set("J.K. Rowling");
        assertThatThrownBy(() -> producer.sendBody("direct:scrape", null))
            .isInstanceOf(CamelExecutionException.class);
        assertThat(publish.getExchanges()).extracting(e -> e.getIn().getHeader(KafkaConstants.KEY))
            .containsExactly("Albert Einstein", "Steve Martin");

        // The failure ended that run on page 1, before page 2 was fetched
        assertThat(fetched).containsExactly(Fixtures.SITE_URL);

        // The failed quote's key was taken out of the repository again, so it goes this
        // time, followed by page 2's quotes
        failToPublishAuthor.set(null);
        publish.reset();
        producer.sendBody("direct:scrape", null);

        assertThat(publish.getExchanges()).extracting(e -> e.getIn().getHeader(KafkaConstants.KEY))
            .containsExactly("J.K. Rowling", "Marilyn Monroe", "Mark Twain");
    }

    private double pagesScraped() {
        var counter = meters.find("quotes.pages.scraped").counter();
        return counter == null ? 0 : counter.count();
    }
}
