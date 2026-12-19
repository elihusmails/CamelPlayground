package com.elihusmails.camelplayground.routes;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

/**
 * Save: takes one Quote per message and inserts it into Postgres with camel-sql.
 * A quote already in the table (same text and author) is skipped, so running
 * the scraper again does not create duplicates.
 */
@Component
public class PersistQuoteRoute extends RouteBuilder {

    public static final String ROUTE_ID = "persist-quote";
    public static final String ENDPOINT = "direct:persistQuote";

    static final String INSERT_SQL = "sql:"
        + "INSERT INTO quotes (text, author, tags) "
        + "VALUES (:#${body.text}, :#${body.author}, :#${body.tagsCsv}) "
        + "ON CONFLICT (text, author) DO NOTHING";

    @Override
    public void configure() {
        from(ENDPOINT)
            .routeId(ROUTE_ID)
            .to(INSERT_SQL).id("insert-quote")
            .log("Saved quote by ${body.author} (rows inserted: ${header.CamelSqlUpdateCount})");
    }
}
