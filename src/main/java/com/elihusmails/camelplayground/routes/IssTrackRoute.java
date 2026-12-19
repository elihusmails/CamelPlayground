package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.iss.IssPosition;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;

/**
 * Consumer side of the ISS pipeline: reads iss-positions into the in-memory IssTrack.
 *
 * Unlike the other consumers, this one commits no offsets, and each app instance
 * joins a consumer group of its own (the group id ends in a random UUID; see
 * iss.consume-uri). Kafka shares a topic's partitions out among the consumers of
 * one group, so instances in one group would split the positions between them.
 * In groups of their own, every instance reads every position, as every queue
 * bound to a fanout exchange gets every message in RabbitMQ. {@code seekTo=BEGINNING}
 * then starts each instance at the oldest position the topic still keeps (six hours'
 * worth: its retention.ms), so the track is rebuilt from Kafka on every start.
 */
@Component
public class IssTrackRoute extends RouteBuilder {

    public static final String ROUTE_ID = "iss-track";

    @Override
    public void configure() {
        onException(JacksonException.class, IllegalArgumentException.class)
            .handled(true)
            .log(LoggingLevel.WARN, "Skipping a bad ISS position: ${exception.message}");

        from("{{iss.consume-uri}}")
            .routeId(ROUTE_ID)
            .unmarshal(new JacksonDataFormat(IssPosition.class))
            .choice()
                .when(method("issTrack", "add"))
                    .to("micrometer:counter:iss.positions.tracked")
                .otherwise()
                    // Not newer than the track: read before, when a rebalance seeks back to the start
                    .to("micrometer:counter:iss.positions.duplicates")
            .end();
    }
}
