package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.InvalidQuoteException;
import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Consumer side of the stream: reads JSON quotes off Kafka, turns each back
 * into a Quote, tidies it with {@code QuoteNormalizer}, and inserts it into
 * Postgres with camel-sql. A quote already in the table (same text and author)
 * is skipped, so a message Kafka delivers twice does not create a duplicate.
 *
 * Where messages come from is the {@code quotes.consume-uri} property: a Kafka
 * topic normally, {@code direct:quotes} in unit tests so no broker is needed.
 *
 * Delivery is at-least-once, with retries and dead letters as described on
 * {@link AtLeastOnceRouteBuilder}; a quote with no text or author can never be
 * saved, so it is dead-lettered at once.
 *
 * The {@code quotes.saved} counter (Micrometer) counts rows inserted; dead letters
 * are counted by their DeadLetterRoute.
 */
@Component
public class PersistQuoteRoute extends AtLeastOnceRouteBuilder {

    public static final String ROUTE_ID = "persist-quote";

    static final String INSERT_SQL = "sql:"
        + "INSERT INTO quotes (text, author, tags) "
        + "VALUES (:#${body.text}, :#${body.author}, :#${body.tagsCsv}) "
        + "ON CONFLICT (text, author) DO NOTHING";

    @Override
    public void configure() {
        atLeastOnceErrorHandling(DeadLetterRoute.uri(DeadLetterRoute.QUOTES), "{{quotes.retry.delay:1000}}",
            InvalidQuoteException.class);

        from("{{quotes.consume-uri}}")
            .routeId(ROUTE_ID)
            .unmarshal(new JacksonDataFormat(Quote.class))
            .bean("quoteNormalizer", "normalize").id("normalize-quote")
            .to(INSERT_SQL).id("insert-quote")
            .process(AtLeastOnceRouteBuilder::commitOffset).id("commit-offset")
            // Count rows actually inserted: 0 for a quote that was already saved
            .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
            .to("micrometer:counter:quotes.saved")
            .log("Saved quote by ${body.author} (rows inserted: ${header.CamelSqlUpdateCount})");
    }
}
