package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.avro.SchemaRegistryUnavailableException;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.kafka.consumer.KafkaManualCommit;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import tools.jackson.core.JacksonException;

/**
 * Base for a route that consumes from Kafka and saves to the database, at least once:
 * a message's offset is committed only after it is saved or dead-lettered (the
 * consumer runs with auto-commit off and breakOnFirstError on). How a failure is
 * handled depends on whether trying again could help:
 * <ul>
 *   <li>Bad input (not JSON, or one of the route's own "never savable" exceptions)
 *       fails the same way every time: it is dead-lettered at once, with no retries.</li>
 *   <li>The database, or Schema Registry, being unavailable may pass: it is retried with
 *       exponential backoff, and if it still fails the exchange fails and the
 *       consumer delivers the message again. Never dead-lettered, so an outage
 *       does not empty the topic into the DLQ.</li>
 *   <li>Anything else, such as a value too long for its column, is retried a
 *       couple of times and then dead-lettered.</li>
 * </ul>
 * Camel picks the onException clause whose exception class is closest to the
 * thrown one (or one of its causes), whatever order they are declared in. The
 * clauses apply to every route in the subclass's configure().
 */
public abstract class AtLeastOnceRouteBuilder extends RouteBuilder {

    /** Retries of a save while the database is unavailable, before Kafka redelivers the message. */
    public static final int MAXIMUM_REDELIVERIES = 3;

    /** Retries of any other failure before the message is dead-lettered. */
    public static final int MAXIMUM_REDELIVERIES_BEFORE_DLQ = 2;

    /**
     * Declares the three onException clauses above.
     *
     * @param deadLetterUri where to send a message that can never be saved: a DeadLetterRoute
     * @param retryDelay    first retry delay in ms, usually a {@code {{...}}} placeholder
     * @param neverSavable  the route's own exceptions for input that can never be saved
     */
    @SafeVarargs
    protected final void atLeastOnceErrorHandling(String deadLetterUri, String retryDelay,
                                                  Class<? extends Throwable>... neverSavable) {
        Class<? extends Throwable>[] badInput = java.util.Arrays.copyOf(neverSavable, neverSavable.length + 1);
        badInput[neverSavable.length] = JacksonException.class;

        // Can never be saved: dead-letter the original message straight away.
        onException(badInput)
            .handled(true)
            .useOriginalMessage()
            .to(deadLetterUri);

        // The database is down or overloaded: back off and retry (1 s, 2 s, 4 s...). Not
        // handled, so if it still fails the consumer goes back to this message later.
        onException(DataAccessResourceFailureException.class,
                    TransientDataAccessException.class,
                    RecoverableDataAccessException.class,
                    SchemaRegistryUnavailableException.class)
            .maximumRedeliveries(MAXIMUM_REDELIVERIES)
            .redeliveryDelay(retryDelay)
            .useExponentialBackOff()
            .backOffMultiplier(2)
            .maximumRedeliveryDelay(30_000)
            .retryAttemptedLogLevel(LoggingLevel.WARN);

        // Anything else: may be a fluke, so retry a little, then dead-letter it.
        onException(Exception.class)
            .maximumRedeliveries(MAXIMUM_REDELIVERIES_BEFORE_DLQ)
            .redeliveryDelay(retryDelay)
            .retryAttemptedLogLevel(LoggingLevel.WARN)
            .handled(true)
            .useOriginalMessage()
            .to(deadLetterUri);
    }

    /**
     * Commits this message's Kafka offset. Does nothing when the message did not come
     * from Kafka with manual commits allowed, such as from a direct: endpoint in unit tests.
     */
    static void commitOffset(Exchange exchange) {
        KafkaManualCommit manualCommit =
            exchange.getIn().getHeader(KafkaConstants.MANUAL_COMMIT, KafkaManualCommit.class);
        if (manualCommit != null) {
            manualCommit.commit();
        }
    }
}
