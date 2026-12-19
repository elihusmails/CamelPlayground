package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.fires.FireDetection;
import com.elihusmails.camelplayground.fires.InvalidFireException;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Consumer side of the fires pipeline: saves each detection into the {@code fires}
 * table, at least once (see AtLeastOnceRouteBuilder). FirePurgeRoute deletes old ones.
 *
 * The consumer URI asks for three consumers (consumersCount=3). They join one
 * consumer group, and Kafka assigns each of them one of the topic's three
 * partitions, so three detections are saved at a time. More consumers than
 * partitions would leave the extra ones idle: partitions are the limit on a group's
 * parallelism. Each partition's offsets are committed by the consumer reading it.
 *
 * Detections never change, so the MERGE only inserts: a detection published again
 * (after a restart of the app; see FiresConfiguration) changes nothing.
 */
@Component
public class PersistFireRoute extends AtLeastOnceRouteBuilder {

    public static final String ROUTE_ID = "persist-fire";

    static final String MERGE_SQL = "sql:"
        + "MERGE INTO fires AS t USING (SELECT"
        + "   CAST(:#id AS VARCHAR(64)) AS id,"
        + "   CAST(:#latitude AS DOUBLE PRECISION) AS latitude,"
        + "   CAST(:#longitude AS DOUBLE PRECISION) AS longitude,"
        + "   CAST(:#acquiredAt AS TIMESTAMP WITH TIME ZONE) AS acquired_at,"
        + "   CAST(:#satellite AS VARCHAR(8)) AS satellite,"
        + "   CAST(:#instrument AS VARCHAR(8)) AS instrument,"
        + "   CAST(:#confidence AS VARCHAR(8)) AS confidence,"
        + "   CAST(:#brightnessK AS DOUBLE PRECISION) AS brightness_k,"
        + "   CAST(:#frpMw AS DOUBLE PRECISION) AS frp_mw,"
        + "   CAST(:#dayNight AS VARCHAR(1)) AS day_night"
        + " ) AS s ON t.id = s.id"
        + " WHEN NOT MATCHED THEN INSERT (id, latitude, longitude, acquired_at, satellite, instrument,"
        + "   confidence, brightness_k, frp_mw, day_night)"
        + " VALUES (s.id, s.latitude, s.longitude, s.acquired_at, s.satellite, s.instrument,"
        + "   s.confidence, s.brightness_k, s.frp_mw, s.day_night)";

    @Override
    public void configure() {
        atLeastOnceErrorHandling(DeadLetterRoute.uri(DeadLetterRoute.FIRES),
            "{{fires.retry.delay:1000}}", InvalidFireException.class);

        from("{{fires.consume-uri}}")
            .routeId(ROUTE_ID)
            .unmarshal(new JacksonDataFormat(FireDetection.class))
            .process(exchange -> validate(exchange.getIn().getBody(FireDetection.class))).id("validate-fire")
            .setBody(exchange -> exchange.getIn().getBody(FireDetection.class).toSqlParameters())
            .to(MERGE_SQL).id("merge-fire")
            .process(AtLeastOnceRouteBuilder::commitOffset).id("commit-fire-offset")
            .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
            .to("micrometer:counter:fires.saved");

    }

    static void validate(FireDetection fire) {
        if (fire.id() == null || fire.id().isBlank() || fire.acquiredAt() == null) {
            throw new InvalidFireException("Fire detection has no id or time: " + fire);
        }
        if (Math.abs(fire.latitude()) > 90 || Math.abs(fire.longitude()) > 180) {
            throw new InvalidFireException("Fire detection " + fire.id() + " is not on Earth");
        }
    }
}
