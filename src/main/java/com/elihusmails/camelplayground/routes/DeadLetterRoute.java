package com.elihusmails.camelplayground.routes;

import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;

/**
 * A dead-letter channel for messages that can never be saved: publishes the
 * original message, unchanged, to a dead-letter topic, with headers that say why
 * it failed and where it came from, counts it, then commits its offset on the
 * source topic so the consumer moves on to the next message.
 *
 * One instance per pipeline (see DeadLetterRoutes), each called from its consumer
 * route's onException clauses (see AtLeastOnceRouteBuilder). It has no error
 * handler of its own: if the dead-letter topic cannot be written to, the failure
 * goes back to the consumer route, the offset is not committed, and Kafka delivers
 * the message again later. A message is never dropped without a copy on the DLQ.
 */
public class DeadLetterRoute extends RouteBuilder {

    /** Route id of the quotes pipeline's dead-letter route. */
    public static final String QUOTES = "quote-dead-letter";
    /** Route id of the earthquakes pipeline's dead-letter route. */
    public static final String EARTHQUAKES = "earthquake-dead-letter";
    /** Route id of the weather alerts pipeline's dead-letter route. */
    public static final String WEATHER_ALERTS = "weather-alert-dead-letter";
    /** Route id of the fires pipeline's dead-letter route. */
    public static final String FIRES = "fire-dead-letter";
    /** Route id of the incidents pipeline's dead-letter route. */
    public static final String INCIDENTS = "incident-dead-letter";
    /**
     * Route id of the incident alerts' dead-letter route. A message neither consumer
     * group can read reaches incidents.dlq once from each, with its own dlqSource.
     */
    public static final String INCIDENT_ALERTS = "incident-alert-dead-letter";

    /** Kafka header on a dead letter: the exception class and message. */
    public static final String ERROR_HEADER = "dlqError";
    /** Kafka header on a dead letter: topic, partition and offset it was read from. */
    public static final String SOURCE_HEADER = "dlqSource";

    private final String routeId;
    private final String deadLetterUri;
    private final String counter;

    /**
     * @param routeId       the route's id; it is called at {@code direct:<routeId>}
     * @param deadLetterUri where dead letters go, usually a {@code {{...}}} placeholder
     * @param counter       the Micrometer counter to increment for each one
     */
    public DeadLetterRoute(String routeId, String deadLetterUri, String counter) {
        this.routeId = routeId;
        this.deadLetterUri = deadLetterUri;
        this.counter = counter;
    }

    /** The endpoint the route with this id listens on. */
    public static String uri(String routeId) {
        return "direct:" + routeId;
    }

    @Override
    public void configure() {
        from(uri(routeId))
            .routeId(routeId)
            .errorHandler(noErrorHandler())
            .setHeader(ERROR_HEADER, simple("${exception.class.name}: ${exception.message}"))
            .setHeader(SOURCE_HEADER,
                simple("${header.CamelKafkaTopic}-${header.CamelKafkaPartition}@${header.CamelKafkaOffset}"))
            .log(LoggingLevel.WARN, "Dead-lettering a message from ${header." + SOURCE_HEADER + "}: "
                + "${header." + ERROR_HEADER + "}")
            .to(deadLetterUri).id(routeId + "-publish")
            .to("micrometer:counter:" + counter)
            .process(AtLeastOnceRouteBuilder::commitOffset).id(routeId + "-commit-offset");
    }
}
