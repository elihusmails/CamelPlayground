package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.springframework.stereotype.Component;

/**
 * Consumer side of the stream: reads JSON quotes off Kafka, turns each back
 * into a Quote, tidies it with {@code QuoteNormalizer}, and inserts it into
 * Postgres with camel-sql. A quote already in the table (same text and author)
 * is skipped, so scraping the same page again does not create duplicates.
 *
 * Where messages come from is the {@code quotes.consume-uri} property: a Kafka
 * topic normally, {@code direct:quotes} in unit tests so no broker is needed.
 */
@Component
public class PersistQuoteRoute extends RouteBuilder {

    public static final String ROUTE_ID = "persist-quote";

    static final String INSERT_SQL = "sql:"
        + "INSERT INTO quotes (text, author, tags) "
        + "VALUES (:#${body.text}, :#${body.author}, :#${body.tagsCsv}) "
        + "ON CONFLICT (text, author) DO NOTHING";

    @Override
    public void configure() {
        from("{{quotes.consume-uri}}")
            .routeId(ROUTE_ID)
            .unmarshal(new JacksonDataFormat(Quote.class))
            .bean("quoteNormalizer", "normalize").id("normalize-quote")
            .to(INSERT_SQL).id("insert-quote")
            .log("Saved quote by ${body.author} (rows inserted: ${header.CamelSqlUpdateCount})");
    }
}
