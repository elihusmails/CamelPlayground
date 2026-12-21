package com.elihusmails.camelplayground.routes;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;
import com.elihusmails.camelplayground.incidents.Incident;
import com.elihusmails.camelplayground.incidents.IncidentAlert;
import com.elihusmails.camelplayground.incidents.InvalidIncidentException;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Raises an alert for each serious incident (see IncidentAlertRules): logs it at
 * WARN, counts it, and saves it in {@code incident_alerts}, whose rows stay after the
 * incident closes, marked with when it did.
 *
 * It reads the same incidents topic as PersistIncidentRoute, in a consumer group of
 * its own (incident-alerts.consume-uri). That is the point of it: in Kafka each
 * group keeps its own offsets, so this one reads every message too, at its own pace,
 * without taking any from the other. (In RabbitMQ a message on a queue goes to one
 * consumer and is gone; reading it twice takes a second queue bound to the exchange.)
 * A new group with autoOffsetReset=earliest starts from the beginning of the topic,
 * so the first time it runs it goes back over every incident the topic still holds.
 * In Kafka UI, the two groups have their own offsets and lag on the same partitions.
 *
 * At least once, like the persist route. The alert's MERGE only inserts, so a
 * repeated message, or the same incident published again with new details, raises
 * nothing new: an alert keeps the incident as it was when first seen to be serious.
 */
@Component
public class IncidentAlertRoute extends AtLeastOnceRouteBuilder {

    public static final String ROUTE_ID = "incident-alert";

    static final String MERGE_SQL = "sql:"
        + "MERGE INTO incident_alerts AS t USING (SELECT"
        + "   CAST(:#id AS VARCHAR(64)) AS id,"
        + "   CAST(:#sequenceNo AS VARCHAR(32)) AS sequence_no,"
        + "   CAST(:#createdAt AS TIMESTAMP WITH TIME ZONE) AS created_at,"
        + "   CAST(:#status AS VARCHAR(32)) AS status,"
        + "   CAST(:#type AS VARCHAR(128)) AS incident_type,"
        + "   CAST(:#agencies AS VARCHAR(512)) AS agencies,"
        + "   CAST(:#location AS VARCHAR(255)) AS location,"
        + "   CAST(:#town AS VARCHAR(128)) AS town,"
        + "   CAST(:#category AS VARCHAR(16)) AS category,"
        + "   CAST(:#latitude AS DOUBLE PRECISION) AS latitude,"
        + "   CAST(:#longitude AS DOUBLE PRECISION) AS longitude,"
        + "   CAST(:#reason AS VARCHAR(128)) AS reason,"
        + "   CAST(:#raisedAt AS TIMESTAMP WITH TIME ZONE) AS raised_at"
        + " ) AS s ON t.id = s.id"
        + " WHEN NOT MATCHED THEN INSERT (id, sequence_no, created_at, status, incident_type, agencies, location,"
        + "   town, category, latitude, longitude, reason, raised_at)"
        + " VALUES (s.id, s.sequence_no, s.created_at, s.status, s.incident_type, s.agencies, s.location,"
        + "   s.town, s.category, s.latitude, s.longitude, s.reason, s.raised_at)";

    static final String END_SQL = "sql:UPDATE incident_alerts SET ended_at = :#endedAt"
        + " WHERE id = :#id AND ended_at IS NULL";

    @Override
    public void configure() {
        atLeastOnceErrorHandling(DeadLetterRoute.uri(DeadLetterRoute.INCIDENT_ALERTS),
            "{{incident-alerts.retry.delay:1000}}", InvalidIncidentException.class);

        from("{{incident-alerts.consume-uri}}")
            .routeId(ROUTE_ID)
            .choice()
                .when(body().isNull())
                    // The incident closed: mark its alert, if it had one
                    .setBody(IncidentAlertRoute::endParameters)
                    .to(END_SQL).id("end-incident-alert")
                    .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
                    .to("micrometer:counter:incident.alerts.ended")
                .otherwise()
                    .unmarshal(new JacksonDataFormat(Incident.class))
                    .process(exchange -> PersistIncidentRoute.validate(exchange.getIn().getBody(Incident.class)))
                        .id("validate-incident-for-alert")
                    .setVariable("reason", method("incidentAlertRules", "reasonFor"))
                    .filter(variable("reason").isNotNull())
                        .setVariable("incident", body())
                        .setBody(exchange -> new IncidentAlert(exchange.getIn().getBody(Incident.class),
                            exchange.getVariable("reason", String.class), Instant.now(), null).toSqlParameters())
                        .to(MERGE_SQL).id("raise-incident-alert")
                        .filter(header("CamelSqlUpdateCount").isEqualTo(1))
                            .setBody(variable("incident"))
                            .log(LoggingLevel.WARN, "ALERT (${variable.reason}): ${body.type()} at "
                                + "${body.location()}, sent ${body.agencies()}")
                            .to("micrometer:counter:incident.alerts.raised")
                        .end()
                    .end()
            .end()
            .process(AtLeastOnceRouteBuilder::commitOffset).id("commit-incident-alert-offset");
    }

    /** The incident's id, and when it closed: its tombstone's time on Kafka, or now. */
    private static Map<String, Object> endParameters(Exchange exchange) {
        Long timestamp = exchange.getIn().getHeader(KafkaConstants.TIMESTAMP, Long.class);
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("id", exchange.getIn().getHeader(KafkaConstants.KEY, String.class));
        params.put("endedAt", SqlValues.timestamp(timestamp == null ? Instant.now() : Instant.ofEpochMilli(timestamp)));
        return params;
    }
}
