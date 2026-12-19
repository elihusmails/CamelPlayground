package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.quotes.InvalidQuoteException;
import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;

/**
 * Consumer side of the stream: reads JSON quotes off Kafka, turns each back
 * into a Quote, tidies it with {@code QuoteNormalizer}, and inserts it into
 * Postgres with camel-sql. A quote already in the table (same text and author)
 * is skipped, so a message Kafka delivers twice does not create a duplicate.
 *
 * Where messages come from is the {@code quotes.consume-uri} property: a Kafka
 * topic normally, {@code direct:quotes} in unit tests so no broker is needed.
 *
 * Delivery is at-least-once: the Kafka offset of a message is committed only
 * after its quote is saved or dead-lettered (the consumer runs with auto-commit
 * off and breakOnFirstError on). How a failure is handled depends on whether
 * trying again could help:
 * <ul>
 *   <li>Bad input (not JSON, no text or author) fails the same way every time:
 *       it goes to the dead-letter topic at once, with no retries.</li>
 *   <li>The database being unavailable may pass: the insert is retried with
 *       exponential backoff, and if it still fails the exchange fails and the
 *       consumer delivers the message again. Never dead-lettered, so an outage
 *       does not empty the topic into the DLQ.</li>
 *   <li>Anything else, such as a value too long for its column, is retried a
 *       couple of times and then dead-lettered.</li>
 * </ul>
 * Camel picks the onException clause whose exception class is closest to the
 * thrown one (or one of its causes), whatever order they are declared in.
 *
 * The {@code quotes.saved} and {@code quotes.dead.lettered} counters (Micrometer)
 * count rows inserted and messages sent to the dead-letter topic.
 */
@Component
public class PersistQuoteRoute extends RouteBuilder {

    public static final String ROUTE_ID = "persist-quote";

    /** Retries of an insert while the database is unavailable, before Kafka redelivers the message. */
    public static final int MAXIMUM_REDELIVERIES = 3;

    /** Retries of any other failure before the message is dead-lettered. */
    public static final int MAXIMUM_REDELIVERIES_BEFORE_DLQ = 2;

    static final String INSERT_SQL = "sql:"
        + "INSERT INTO quotes (text, author, tags) "
        + "VALUES (:#${body.text}, :#${body.author}, :#${body.tagsCsv}) "
        + "ON CONFLICT (text, author) DO NOTHING";

    @Override
    public void configure() {
        // Can never be saved: dead-letter the original message straight away.
        onException(JacksonException.class, InvalidQuoteException.class)
            .handled(true)
            .useOriginalMessage()
            .to(DeadLetterRoute.URI);

        // The database is down or overloaded: back off and retry (1 s, 2 s, 4 s...). Not
        // handled, so if it still fails the consumer goes back to this message later.
        onException(DataAccessResourceFailureException.class,
                    TransientDataAccessException.class,
                    RecoverableDataAccessException.class)
            .maximumRedeliveries(MAXIMUM_REDELIVERIES)
            .redeliveryDelay("{{quotes.retry.delay:1000}}")
            .useExponentialBackOff()
            .backOffMultiplier(2)
            .maximumRedeliveryDelay(30_000)
            .retryAttemptedLogLevel(LoggingLevel.WARN);

        // Anything else: may be a fluke, so retry a little, then dead-letter it.
        onException(Exception.class)
            .maximumRedeliveries(MAXIMUM_REDELIVERIES_BEFORE_DLQ)
            .redeliveryDelay("{{quotes.retry.delay:1000}}")
            .retryAttemptedLogLevel(LoggingLevel.WARN)
            .handled(true)
            .useOriginalMessage()
            .to(DeadLetterRoute.URI);

        from("{{quotes.consume-uri}}")
            .routeId(ROUTE_ID)
            .unmarshal(new JacksonDataFormat(Quote.class))
            .bean("quoteNormalizer", "normalize").id("normalize-quote")
            .to(INSERT_SQL).id("insert-quote")
            .process(PersistQuoteRoute::commitOffset).id("commit-offset")
            // Count rows actually inserted: 0 for a quote that was already saved
            .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
            .to("micrometer:counter:quotes.saved")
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
