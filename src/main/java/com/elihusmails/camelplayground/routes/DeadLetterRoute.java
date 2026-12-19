package com.elihusmails.camelplayground.routes;

import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

/**
 * The dead-letter channel for quotes that can never be saved: publishes the
 * original message, unchanged, to the dead-letter topic ({@code quotes.dlq-uri}),
 * with headers that say why it failed and where it came from, then commits its
 * offset on the quotes topic so the consumer moves on to the next message.
 *
 * PersistQuoteRoute calls this from its onException clauses. It has no error
 * handler of its own: if the dead-letter topic cannot be written to, the failure
 * goes back to PersistQuoteRoute, the offset is not committed, and Kafka delivers
 * the message again later. A message is never dropped without a copy on the DLQ.
 */
@Component
public class DeadLetterRoute extends RouteBuilder {

    public static final String ROUTE_ID = "quote-dead-letter";
    public static final String URI = "direct:quote-dead-letter";

    /** Kafka header on a dead letter: the exception class and message. */
    public static final String ERROR_HEADER = "dlqError";
    /** Kafka header on a dead letter: topic, partition and offset it was read from. */
    public static final String SOURCE_HEADER = "dlqSource";

    @Override
    public void configure() {
        from(URI)
            .routeId(ROUTE_ID)
            .errorHandler(noErrorHandler())
            .setHeader(ERROR_HEADER, simple("${exception.class.name}: ${exception.message}"))
            .setHeader(SOURCE_HEADER,
                simple("${header.CamelKafkaTopic}-${header.CamelKafkaPartition}@${header.CamelKafkaOffset}"))
            .log(LoggingLevel.WARN, "Dead-lettering a message from ${header." + SOURCE_HEADER + "}: "
                + "${header." + ERROR_HEADER + "}")
            .to("{{quotes.dlq-uri}}").id("publish-dead-letter")
            .to("micrometer:counter:quotes.dead.lettered")
            .process(PersistQuoteRoute::commitOffset).id("commit-dead-letter-offset");
    }
}
