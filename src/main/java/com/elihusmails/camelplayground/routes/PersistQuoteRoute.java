package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;

/**
 * Consumer side of the stream: reads JSON quotes off Kafka, turns each back
 * into a Quote, tidies it with {@code QuoteNormalizer}, and inserts it into
 * Postgres with camel-sql. A quote already in the table (same text and author)
 * is skipped, so scraping the same page again does not create duplicates.
 *
 * Where messages come from is the {@code quotes.consume-uri} property: a Kafka
 * topic normally, {@code direct:quotes} in unit tests so no broker is needed.
 *
 * Delivery is at-least-once: the Kafka offset of a message is committed only
 * after its quote is saved (the consumer runs with auto-commit off and
 * breakOnFirstError on). When the insert fails, for example because Postgres is
 * down, the route retries it a few times and then gives up on the exchange; the
 * consumer then goes back to that message and tries again, so it is never
 * skipped. A message that is not valid JSON can never be saved, so it is logged
 * and committed instead, rather than blocking the messages behind it.
 */
@Component
public class PersistQuoteRoute extends RouteBuilder {

    public static final String ROUTE_ID = "persist-quote";

    /** Retries of a failed insert in the route itself before Kafka redelivers the message. */
    public static final int MAXIMUM_REDELIVERIES = 3;

    static final String INSERT_SQL = "sql:"
        + "INSERT INTO quotes (text, author, tags) "
        + "VALUES (:#${body.text}, :#${body.author}, :#${body.tagsCsv}) "
        + "ON CONFLICT (text, author) DO NOTHING";

    @Override
    public void configure() {
        // A message that is not a JSON quote fails the same way on every attempt: skip it.
        onException(JacksonException.class)
            .handled(true)
            .log(LoggingLevel.WARN, "Skipping a message that is not a JSON quote: ${exception.message}")
            .process(PersistQuoteRoute::commitOffset);

        // Anything else, such as the database being down, may succeed later: retry here
        // first; if that fails too, the exchange fails and the consumer redelivers it.
        onException(Exception.class)
            .maximumRedeliveries(MAXIMUM_REDELIVERIES)
            .redeliveryDelay(1000)
            .retryAttemptedLogLevel(LoggingLevel.WARN);

        from("{{quotes.consume-uri}}")
            .routeId(ROUTE_ID)
            .unmarshal(new JacksonDataFormat(Quote.class))
            .bean("quoteNormalizer", "normalize").id("normalize-quote")
            .to(INSERT_SQL).id("insert-quote")
            .process(PersistQuoteRoute::commitOffset).id("commit-offset")
            .log("Saved quote by ${body.author} (rows inserted: ${header.CamelSqlUpdateCount})");
    }

    /**
     * Commits this message's Kafka offset. Does nothing when the message did not come
     * from Kafka with manual commits allowed, such as from direct:quotes in unit tests.
     */
    static void commitOffset(Exchange exchange) {
        KafkaManualCommit manualCommit =
            exchange.getIn().getHeader(KafkaConstants.MANUAL_COMMIT, KafkaManualCommit.class);
        if (manualCommit != null) {
            manualCommit.commit();
        }
    }
}
