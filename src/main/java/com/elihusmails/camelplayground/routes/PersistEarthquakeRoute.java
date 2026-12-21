package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.avro.UnreadableMessageException;
import com.elihusmails.camelplayground.earthquakes.Earthquake;
import com.elihusmails.camelplayground.earthquakes.InvalidEarthquakeException;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Consumer side of the earthquakes pipeline: reads Avro earthquakes off Kafka
 * (see EarthquakeAvro), checks each, and saves it into the {@code earthquakes}
 * table, at least once (see AtLeastOnceRouteBuilder). A message that isn't Avro,
 * or an earthquake with no id, time or position, is dead-lettered at once; while
 * Schema Registry can't be reached, the message is retried and never dead-lettered.
 *
 * The message is read with the schema it was written with, looked up in Schema
 * Registry by the id in its first bytes, and resolved against the schema this app
 * was built with: an older message still reads after the schema gains a field.
 *
 * The table holds the latest revision of each event. The save is a SQL MERGE (an
 * upsert, in both Postgres and H2): a new event is inserted, a later revision
 * replaces the saved one, and an older or repeated one changes nothing, so a
 * message Kafka delivers twice, or out of date, does no harm.
 */
@Component
public class PersistEarthquakeRoute extends AtLeastOnceRouteBuilder {

    public static final String ROUTE_ID = "persist-earthquake";

    /** Parameters come from Earthquake.toSqlParameters; the CASTs give Postgres their types. */
    static final String MERGE_SQL = "sql:"
        + "MERGE INTO earthquakes AS t USING (SELECT"
        + "   CAST(:#id AS VARCHAR(32)) AS id,"
        + "   CAST(:#magnitude AS DOUBLE PRECISION) AS magnitude,"
        + "   CAST(:#magnitudeType AS VARCHAR(16)) AS magnitude_type,"
        + "   CAST(:#place AS VARCHAR(255)) AS place,"
        + "   CAST(:#occurredAt AS TIMESTAMP WITH TIME ZONE) AS occurred_at,"
        + "   CAST(:#updatedAt AS TIMESTAMP WITH TIME ZONE) AS updated_at,"
        + "   CAST(:#longitude AS DOUBLE PRECISION) AS longitude,"
        + "   CAST(:#latitude AS DOUBLE PRECISION) AS latitude,"
        + "   CAST(:#depthKm AS DOUBLE PRECISION) AS depth_km,"
        + "   CAST(:#status AS VARCHAR(16)) AS status,"
        + "   CAST(:#eventType AS VARCHAR(32)) AS event_type,"
        + "   CAST(:#url AS VARCHAR(255)) AS url,"
        + "   CAST(:#alert AS VARCHAR(8)) AS alert,"
        + "   CAST(:#tsunami AS BOOLEAN) AS tsunami,"
        + "   CAST(:#felt AS INTEGER) AS felt"
        + " ) AS s ON t.id = s.id"
        + " WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET"
        + "   magnitude = s.magnitude, magnitude_type = s.magnitude_type, place = s.place,"
        + "   occurred_at = s.occurred_at, updated_at = s.updated_at, longitude = s.longitude,"
        + "   latitude = s.latitude, depth_km = s.depth_km, status = s.status,"
        + "   event_type = s.event_type, url = s.url, alert = s.alert, tsunami = s.tsunami,"
        + "   felt = s.felt"
        + " WHEN NOT MATCHED THEN INSERT (id, magnitude, magnitude_type, place, occurred_at,"
        + "   updated_at, longitude, latitude, depth_km, status, event_type, url, alert, tsunami, felt)"
        + " VALUES (s.id, s.magnitude, s.magnitude_type, s.place, s.occurred_at, s.updated_at,"
        + "   s.longitude, s.latitude, s.depth_km, s.status, s.event_type, s.url, s.alert, s.tsunami,"
        + "   s.felt)";

    @Override
    public void configure() {
        atLeastOnceErrorHandling(DeadLetterRoute.uri(DeadLetterRoute.EARTHQUAKES),
            "{{earthquakes.retry.delay:1000}}", InvalidEarthquakeException.class,
            UnreadableMessageException.class);

        from("{{earthquakes.consume-uri}}")
            .routeId(ROUTE_ID)
            .bean("earthquakeAvro", "deserialize").id("deserialize-earthquake")
            .bean("earthquakeValidator", "validate").id("validate-earthquake")
            .setVariable("earthquake", body())
            .setBody(exchange -> exchange.getIn().getBody(Earthquake.class).toSqlParameters())
            .to(MERGE_SQL).id("merge-earthquake")
            .process(AtLeastOnceRouteBuilder::commitOffset).id("commit-earthquake-offset")
            // Rows inserted or updated: 0 for a revision that was not newer
            .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
            .to("micrometer:counter:earthquakes.saved")
            .setBody(variable("earthquake"))
            .log("Saved earthquake ${body.id()} (rows changed: ${header.CamelSqlUpdateCount})");
    }
}
