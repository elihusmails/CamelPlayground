package com.elihusmails.camelplayground.routes;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Every hour, deletes the fire detections older than {@code fires.keep-hours} (72 by
 * default). FIRMS's file only covers the past day, so the table keeps a few days.
 * A failure is logged and tried again on the next tick.
 *
 * The fires topic forgets old messages in the same way, by its retention.ms; this
 * is the table's equivalent.
 */
@Component
public class FirePurgeRoute extends RouteBuilder {

    public static final String ROUTE_ID = "purge-fires";

    private final Duration keep;

    public FirePurgeRoute(@Value("${fires.keep-hours:72}") long keepHours) {
        this.keep = Duration.ofHours(keepHours);
    }

    @Override
    public void configure() {
        from("timer:purgeFires?period={{fires.purge-period:3600000}}&delay={{fires.purge-delay:60000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{fires.purge-enabled:true}}")
            .setBody(exchange -> Map.of("cutoff", SqlValues.timestamp(Instant.now().minus(keep))))
            .to("sql:DELETE FROM fires WHERE acquired_at < :#cutoff").id("delete-old-fires")
            .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
            .to("micrometer:counter:fires.purged")
            .log("Deleted ${header.CamelSqlUpdateCount} fire detections older than " + keep.toHours() + " hours");
    }
}
