package com.elihusmails.camelplayground.routes;

import com.elihusmails.camelplayground.weather.InvalidWeatherAlertException;
import com.elihusmails.camelplayground.weather.WeatherAlert;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Consumer side of the weather alerts pipeline: keeps the {@code weather_alerts}
 * table in step with the compacted weather-alerts topic, at least once (see
 * AtLeastOnceRouteBuilder).
 * <ul>
 *   <li>A message with a value is an alert: MERGEd in, so a repeat changes nothing new.</li>
 *   <li>A tombstone (a key with a null value) means the alert ended: its row is deleted.
 *       Deleting a row that is already gone is fine too, so a repeated tombstone does no harm.</li>
 * </ul>
 * Read from the beginning, the topic holds the latest message for each key (once
 * compacted), so this route rebuilds the table from scratch: see the README for
 * trying that by resetting the consumer group's offsets.
 */
@Component
public class PersistWeatherAlertRoute extends AtLeastOnceRouteBuilder {

    public static final String ROUTE_ID = "persist-weather-alert";

    static final String MERGE_SQL = "sql:"
        + "MERGE INTO weather_alerts AS t USING (SELECT"
        + "   CAST(:#id AS VARCHAR(255)) AS id,"
        + "   CAST(:#eventName AS VARCHAR(128)) AS event_name,"
        + "   CAST(:#headline AS VARCHAR(512)) AS headline,"
        + "   CAST(:#severity AS VARCHAR(16)) AS severity,"
        + "   CAST(:#certainty AS VARCHAR(16)) AS certainty,"
        + "   CAST(:#urgency AS VARCHAR(16)) AS urgency,"
        + "   CAST(:#areaDesc AS VARCHAR) AS area_desc,"
        + "   CAST(:#senderName AS VARCHAR(128)) AS sender_name,"
        + "   CAST(:#sent AS TIMESTAMP WITH TIME ZONE) AS sent,"
        + "   CAST(:#effective AS TIMESTAMP WITH TIME ZONE) AS effective,"
        + "   CAST(:#onset AS TIMESTAMP WITH TIME ZONE) AS onset,"
        + "   CAST(:#expires AS TIMESTAMP WITH TIME ZONE) AS expires,"
        + "   CAST(:#ends AS TIMESTAMP WITH TIME ZONE) AS ends,"
        + "   CAST(:#messageType AS VARCHAR(16)) AS message_type,"
        + "   CAST(:#description AS VARCHAR) AS description,"
        + "   CAST(:#instruction AS VARCHAR) AS instruction,"
        + "   CAST(:#zones AS VARCHAR) AS zones,"
        + "   CAST(:#geometry AS VARCHAR) AS geometry,"
        + "   CAST(:#geometrySource AS VARCHAR(8)) AS geometry_source,"
        + "   CAST(:#west AS DOUBLE PRECISION) AS west,"
        + "   CAST(:#south AS DOUBLE PRECISION) AS south,"
        + "   CAST(:#east AS DOUBLE PRECISION) AS east,"
        + "   CAST(:#north AS DOUBLE PRECISION) AS north"
        + " ) AS s ON t.id = s.id"
        // NWS alerts never change, but an alert may come again with an area its first
        // copy lacked (a zone that failed to fetch the first time)
        + " WHEN MATCHED THEN UPDATE SET"
        + "   geometry = s.geometry, geometry_source = s.geometry_source,"
        + "   west = s.west, south = s.south, east = s.east, north = s.north"
        + " WHEN NOT MATCHED THEN INSERT (id, event_name, headline, severity, certainty, urgency, area_desc,"
        + "   sender_name, sent, effective, onset, expires, ends, message_type, description, instruction,"
        + "   zones, geometry, geometry_source, west, south, east, north)"
        + " VALUES (s.id, s.event_name, s.headline, s.severity, s.certainty, s.urgency, s.area_desc,"
        + "   s.sender_name, s.sent, s.effective, s.onset, s.expires, s.ends, s.message_type,"
        + "   s.description, s.instruction, s.zones, s.geometry, s.geometry_source,"
        + "   s.west, s.south, s.east, s.north)";

    static final String DELETE_SQL = "sql:DELETE FROM weather_alerts WHERE id = :#${header." + KafkaConstants.KEY + "}";

    @Override
    public void configure() {
        atLeastOnceErrorHandling(DeadLetterRoute.uri(DeadLetterRoute.WEATHER_ALERTS),
            "{{weather-alerts.retry.delay:1000}}", InvalidWeatherAlertException.class);

        from("{{weather-alerts.consume-uri}}")
            .routeId(ROUTE_ID)
            .choice()
                .when(body().isNull())
                    .to(DELETE_SQL).id("delete-weather-alert")
                    .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
                    .to("micrometer:counter:weather.alerts.deleted")
                    .log("Weather alert ${header." + KafkaConstants.KEY + "} ended (rows deleted: "
                        + "${header.CamelSqlUpdateCount})")
                .otherwise()
                    .unmarshal(new JacksonDataFormat(WeatherAlert.class))
                    .process(exchange -> validate(exchange.getIn().getBody(WeatherAlert.class)))
                        .id("validate-weather-alert")
                    .setVariable("alert", body())
                    .setBody(exchange -> exchange.getIn().getBody(WeatherAlert.class).toSqlParameters())
                    .to(MERGE_SQL).id("merge-weather-alert")
                    .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, header("CamelSqlUpdateCount"))
                    .to("micrometer:counter:weather.alerts.saved")
                    .setBody(variable("alert"))
                    .log("Saved weather alert: ${body.event()} for ${body.areaDesc()}")
            .end()
            .process(AtLeastOnceRouteBuilder::commitOffset).id("commit-weather-alert-offset");
    }

    static void validate(WeatherAlert alert) {
        if (alert.id() == null || alert.id().isBlank()) {
            throw new InvalidWeatherAlertException("Weather alert has no id");
        }
        if (alert.event() == null || alert.severity() == null) {
            throw new InvalidWeatherAlertException("Weather alert " + alert.id() + " has no event or severity");
        }
        if (alert.sent() == null || alert.expires() == null) {
            throw new InvalidWeatherAlertException("Weather alert " + alert.id() + " has no sent or expires time");
        }
    }
}
