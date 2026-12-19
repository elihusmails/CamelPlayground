package com.elihusmails.camelplayground.routes;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.stereotype.Component;

/**
 * Fires on a timer and logs a heartbeat message. The period is configurable
 * through the {@code heartbeat.period} property (milliseconds).
 * {@code includeMetadata=true} makes the timer set the CamelTimerCounter header.
 */
@Component
public class HeartbeatRoute extends RouteBuilder {

    public static final String ROUTE_ID = "heartbeat";

    @Override
    public void configure() {
        from("timer:heartbeat?period={{heartbeat.period:5000}}&includeMetadata=true")
            .routeId(ROUTE_ID)
            .setBody(simple("Heartbeat #${header.CamelTimerCounter} at ${date:now:yyyy-MM-dd'T'HH:mm:ss}"))
            .to("log:heartbeat");
    }
}
