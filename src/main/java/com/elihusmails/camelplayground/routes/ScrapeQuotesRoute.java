package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.stereotype.Component;

/**
 * Producer side of the stream: on a timer, GET a quotes.toscrape.com page,
 * parse it with Jsoup into Quote objects, and publish each new one to Kafka as JSON.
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

    private final IdempotentRepository publishedQuotes;

    public ScrapeQuotesRoute(IdempotentRepository publishedQuotes) {
        this.publishedQuotes = publishedQuotes;
    }

    @Override
    public void configure() {
        from("timer:scrapeQuotes?period={{scraper.period:60000}}&delay={{scraper.delay:1000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{scraper.enabled:true}}")
            .log("Scraping {{scraper.url}}")
            .to("{{scraper.url}}").id("fetch-page")
            .convertBodyTo(String.class)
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
                .end()
            .end();
    }
}
