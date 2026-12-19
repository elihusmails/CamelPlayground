package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.Quote;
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
                .idempotentConsumer(simple("${body.fingerprint}"), publishedQuotes).id("skip-published")
                    .log("New quote by ${body.author}")
                    .setHeader(KafkaConstants.KEY, simple("${body.author}"))
                    .marshal(new JacksonDataFormat(Quote.class))
                    .to("{{quotes.publish-uri}}").id("publish-quote")
                .end()
            .end();
    }
}
