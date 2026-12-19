package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Producer side of the stream: on a timer, GET quotes.toscrape.com page by page,
 * parse each with Jsoup into Quote objects, and publish each new one to Kafka as JSON.
 *
 * A loop (loopDoWhile) follows each page's Next link until the last page, or until
 * {@code scraper.max-pages} pages, in case the site ever links in a circle. It waits
 * {@code scraper.page-delay} ms between pages.
 *
 * An idempotent consumer skips quotes published by an earlier scrape. It keys each
 * quote by its fingerprint (a hash of author and text) and keeps the keys in the
 * {@code publishedQuotes} repository in Postgres. A key is added before the quote is
 * published and removed again if publishing fails, so a failed quote is tried again
 * on the next scrape. The {@code quotes} table's unique constraint stays as a second
 * guard, for a message Kafka delivers twice.
 *
 * The {@code quotes.published} and {@code quotes.duplicates} counters (Micrometer, so
 * on /actuator/metrics and /actuator/prometheus) show how many quotes each run found new.
 *
 * The author is used as the Kafka message key, so all quotes by one author
 * land on the same partition (and so stay in order relative to each other).
 *
 * Where messages go is the {@code quotes.publish-uri} property: a Kafka topic
 * normally, {@code direct:quotes} in unit tests so no broker is needed.
 */
@Component
public class ScrapeQuotesRoute extends RouteBuilder {

    public static final String ROUTE_ID = "scrape-quotes";

    /** Exchange variable: the URL of the page to fetch next, null after the last one. */
    public static final String PAGE = "page";
    /** Exchange variable: how many pages this run has fetched so far. */
    public static final String PAGES_FETCHED = "pagesFetched";

    private final IdempotentRepository publishedQuotes;

    public ScrapeQuotesRoute(@Qualifier("publishedQuotes") IdempotentRepository publishedQuotes) {
        this.publishedQuotes = publishedQuotes;
    }

    @Override
    public void configure() {
        from("timer:scrapeQuotes?period={{scraper.period:60000}}&delay={{scraper.delay:1000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{scraper.enabled:true}}")
            // Variables live on the exchange, beside the message rather than in it, so
            // they are not sent as HTTP headers and survive each page's new body
            .setVariable(PAGE, simple("{{scraper.url}}"))
            .setVariable(PAGES_FETCHED, constant(0))
            .loopDoWhile(simple("${variable." + PAGE + "} != null"
                    + " && ${variable." + PAGES_FETCHED + "} < {{scraper.max-pages:20}}"))
                .log("Scraping ${variable." + PAGE + "}")
                // Each request starts clean: no headers left from the last page's response,
                // and no body (the last page's quotes) - camel-http POSTs any body it has
                .removeHeaders("*")
                .setBody(constant(null))
                .setHeader(Exchange.HTTP_METHOD, constant("GET"))
                .toD("${variable." + PAGE + "}").id("fetch-page")
                .convertBodyTo(String.class)
                .process(exchange -> exchange.setVariable(PAGES_FETCHED,
                    exchange.getVariable(PAGES_FETCHED, Integer.class) + 1))
                // Where to go next, read before the page's HTML is replaced by its quotes
                .setVariable(PAGE, method("quoteParser", "nextPage(${body}, ${variable." + PAGE + "})"))
                .bean("quoteParser", "parse")
                .log("Parsed ${body.size()} quotes")
                .split(body())
                    // skipDuplicate(false) lets a duplicate through, marked with the
                    // CamelDuplicateMessage property, so it can be counted before it is dropped
                    .idempotentConsumer(simple("${body.fingerprint}"), publishedQuotes).skipDuplicate(false)
                        .id("skip-published")
                        .filter(exchangeProperty(Exchange.DUPLICATE_MESSAGE).isEqualTo(true))
                            .to("micrometer:counter:quotes.duplicates")
                            .stop()
                        .end()
                        .log("New quote by ${body.author}")
                        .setHeader(KafkaConstants.KEY, simple("${body.author}"))
                        .marshal(new JacksonDataFormat(Quote.class))
                        .to("{{quotes.publish-uri}}").id("publish-quote")
                        .to("micrometer:counter:quotes.published")
                    .end() // idempotent consumer
                .end() // split
                // Go easy on the site: a pause before the next page, if there is one
                .filter(simple("${variable." + PAGE + "} != null"))
                    // delay() is a block too (it can hold steps of its own), so it needs
                    // an end() of its own before the filter's
                    .delay(simple("{{scraper.page-delay:250}}")).id("page-delay").end()
                .end() // filter
            .end() // loop
            .log("Scraped ${variable." + PAGES_FETCHED + "} pages")
            .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, variable(PAGES_FETCHED))
            .to("micrometer:counter:quotes.pages.scraped");
    }
}
