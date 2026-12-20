package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.incidents.Incident;
import com.elihusmails.camelplayground.incidents.InvalidIncidentException;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Consumer side of the incidents pipeline: keeps the {@code incidents} table in step
 * with the compacted incidents topic, at least once (see AtLeastOnceRouteBuilder).
 * <ul>
 *   <li>An incident is MERGEd in: inserted if new, its details replaced if changed.</li>
 *   <li>A tombstone means the incident closed: its row is deleted.</li>
 * </ul>
 * One of three consumer groups on the topic; see IncidentFeedRoute.
 */
@Component
public class PersistIncidentRoute extends AtLeastOnceRouteBuilder {

    public static final String ROUTE_ID = "persist-incident";

    private static final String COLUMNS = "CAST(:#id AS VARCHAR(64)) AS id,"
        + "   CAST(:#sequenceNo AS VARCHAR(32)) AS sequence_no,"
        + "   CAST(:#createdAt AS TIMESTAMP WITH TIME ZONE) AS created_at,"
        + "   CAST(:#status AS VARCHAR(32)) AS status,"
        + "   CAST(:#type AS VARCHAR(128)) AS incident_type,"
        + "   CAST(:#agencies AS VARCHAR(512)) AS agencies,"
        + "   CAST(:#location AS VARCHAR(255)) AS location,"
        + "   CAST(:#town AS VARCHAR(128)) AS town,"
        + "   CAST(:#category AS VARCHAR(16)) AS category,"
        + "   CAST(:#latitude AS DOUBLE PRECISION) AS latitude,"
        + "   CAST(:#longitude AS DOUBLE PRECISION) AS longitude";

    static final String MERGE_SQL = "sql:"
        + "MERGE INTO incidents AS t USING (SELECT " + COLUMNS + ") AS s ON t.id = s.id"
        + " WHEN MATCHED THEN UPDATE SET status = s.status, incident_type = s.incident_type,"
        + "   agencies = s.agencies, location = s.location, town = s.town, category = s.category,"
        + "   latitude = s.latitude, longitude = s.longitude"
        + " WHEN NOT MATCHED THEN INSERT (id, sequence_no, created_at, status, incident_type, agencies, location,"
        + "   town, category, latitude, longitude)"
        + " VALUES (s.id, s.sequence_no, s.created_at, s.status, s.incident_type, s.agencies, s.location,"
        + "   s.town, s.category, s.latitude, s.longitude)";

    static final String DELETE_SQL = "sql:DELETE FROM incidents WHERE id = :#${header." + KafkaConstants.KEY + "}";

    @Override
    public void configure() {
        atLeastOnceErrorHandling(DeadLetterRoute.uri(DeadLetterRoute.INCIDENTS),
            "{{incidents.retry.delay:1000}}", InvalidIncidentException.class);

        from("{{incidents.consume-uri}}")
            .routeId(ROUTE_ID)
            .choice()
                .when(body().isNull())
                    .to(DELETE_SQL).id("delete-incident")
                    .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
                    .to("micrometer:counter:incidents.deleted")
                .otherwise()
                    .unmarshal(new JacksonDataFormat(Incident.class))
                    .process(exchange -> validate(exchange.getIn().getBody(Incident.class))).id("validate-incident")
                    .setVariable("incident", body())
                    .setBody(exchange -> exchange.getIn().getBody(Incident.class).toSqlParameters())
                    .to(MERGE_SQL).id("merge-incident")
                    .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
                    .to("micrometer:counter:incidents.saved")
                    .setBody(variable("incident"))
                    .log("Saved incident ${body.type()} at ${body.location()}")
            .end()
            .process(AtLeastOnceRouteBuilder::commitOffset).id("commit-incident-offset");
    }

    static void validate(Incident incident) {
        if (incident.id() == null || incident.id().isBlank() || incident.createdAt() == null) {
            throw new InvalidIncidentException("Incident has no id or creation time: " + incident);
        }
        if (incident.type() == null || incident.category() == null) {
            throw new InvalidIncidentException("Incident " + incident.id() + " has no type or category");
        }
        if (Math.abs(incident.latitude()) > 90 || Math.abs(incident.longitude()) > 180) {
            throw new InvalidIncidentException("Incident " + incident.id() + " is not on Earth");
        }
    }
}
