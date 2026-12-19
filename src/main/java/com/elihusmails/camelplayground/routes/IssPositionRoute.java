package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.iss.IssPosition;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.springframework.stereotype.Component;

/**
 * Producer side of the ISS pipeline: every 5 seconds, ask wheretheiss.at where the
 * International Space Station is, and publish the answer to the iss-positions topic.
 *
 * There is no idempotent consumer here, as every answer is a new moment. Every
 * message has the same key, the ISS's catalogue number, and the topic has one
 * partition, so the positions stay in the order they were taken.
 *
 * A failed fetch (the service is down, or answers 429 Too Many Requests) is logged
 * and counted, and the next tick tries again; one missing point does not matter.
 */
@Component
public class IssPositionRoute extends RouteBuilder {

    public static final String ROUTE_ID = "iss-position";

    /** The ISS's NORAD catalogue number, and the key of every message. */
    public static final String ISS = "25544";

    @Override
    public void configure() {
        onException(Exception.class)
            .handled(true)
            .log(LoggingLevel.WARN, "Could not fetch or publish the ISS position: ${exception.message}")
            .to("micrometer:counter:iss.fetch.failures");

        from("timer:iss?period={{iss.period:5000}}&delay={{iss.delay:5000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{iss.enabled:true}}")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .to("{{iss.url}}").id("fetch-iss-position")
            .convertBodyTo(String.class)
            .bean("issPositionParser", "parse")
            .setHeader(KafkaConstants.KEY, constant(ISS))
            .marshal(new JacksonDataFormat(IssPosition.class))
            .to("{{iss.publish-uri}}").id("publish-iss-position")
            .to("micrometer:counter:iss.positions.published");
    }
}
