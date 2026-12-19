package com.elihusmails.camelplayground.routes;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

/**
 * Fetch and parse: on a timer, GET a quotes.toscrape.com page, parse it with
 * Jsoup into Quote objects, and hand each one to {@link PersistQuoteRoute#ENDPOINT}.
 *
 * The hand-off endpoint is the seam between "fetch/parse" and "save", so a
 * broker such as Kafka can later sit between the two routes.
 */
@Component
public class ScrapeQuotesRoute extends RouteBuilder {

    public static final String ROUTE_ID = "scrape-quotes";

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
                .to(PersistQuoteRoute.ENDPOINT)
            .end();
    }
}
