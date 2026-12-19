package com.elihusmails.camelplayground.routes;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.elihusmails.camelplayground.weather.WeatherAlert;
import org.apache.camel.Exchange;
import org.apache.camel.LoggingLevel;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.springframework.stereotype.Component;

/**
 * Producer side of the weather alerts pipeline. Every minute it GETs the NWS's
 * active alerts and compares them with the alerts already saved:
 * <ul>
 *   <li>An alert not saved yet is published to the weather-alerts topic, keyed by
 *       its id, with its area filled in from its zones if the NWS sent no polygon
 *       (fetching any zone not seen before; see WeatherZones).</li>
 *   <li>A saved alert that is no longer active (it expired, or a newer one replaced
 *       it) is published as a <em>tombstone</em>: its key with a null value.</li>
 * </ul>
 * The topic is compacted (cleanup.policy=compact): rather than deleting messages by
 * age, Kafka keeps at least the latest message for each key, and in time removes a
 * key whose latest message is a tombstone. So the topic is the set of active alerts
 * itself, and a new consumer reading it from the start rebuilds the table exactly:
 * every alert still active, and none of the ones that ended.
 *
 * Comparing with the saved alerts means reading the consumer's table, which ties the
 * two sides together more than the other pipelines do; the gain is that no alert is
 * forgotten across a restart. An alert published but not saved yet is published
 * again on the next fetch; the MERGE makes that harmless.
 */
@Component
public class WeatherAlertFeedRoute extends RouteBuilder {

    public static final String ROUTE_ID = "weather-alert-feed";
    public static final String ZONES_ROUTE_ID = "weather-alert-zones";

    /** Variables: the alerts to publish, and the ids of the ones that ended. */
    private static final String NEW = "newAlerts";
    private static final String ENDED = "endedAlerts";

    @Override
    public void configure() {
        from("timer:weatherAlerts?period={{weather-alerts.period:60000}}&delay={{weather-alerts.delay:5000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{weather-alerts.enabled:true}}")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            // The NWS asks every client to say who it is
            .setHeader("User-Agent", simple("${properties:weather-alerts.user-agent}"))
            .setHeader("Accept", constant("application/geo+json"))
            .to("{{weather-alerts.url}}").id("fetch-weather-alerts")
            .convertBodyTo(String.class)
            // Drop the response's headers, or camel-http would send them with the zone requests
            .removeHeaders("*")
            .bean("weatherAlertParser", "parse")
            .setVariable("active", body())
            .to("sql:SELECT id FROM weather_alerts").id("saved-weather-alerts")
            .process(WeatherAlertFeedRoute::compare)
            .log("${variable.active.size()} active weather alerts: ${variable." + NEW + ".size()} new, "
                + "${variable." + ENDED + ".size()} ended")
            .split(variable(ENDED))
                .setHeader(KafkaConstants.KEY, body())
                .setBody(exchange -> null)
                .to("{{weather-alerts.publish-uri}}").id("publish-weather-alert-tombstone")
                .to("micrometer:counter:weather.alerts.ended")
            .end()
            .split(variable(NEW))
                .to("direct:" + ZONES_ROUTE_ID)
                .setHeader(KafkaConstants.KEY, simple("${body.id()}"))
                .marshal(new JacksonDataFormat(WeatherAlert.class))
                .to("{{weather-alerts.publish-uri}}").id("publish-weather-alert")
                .to("micrometer:counter:weather.alerts.published")
            .end();

        // Fills in an alert's area from its zones' outlines, fetching any not kept yet
        from("direct:" + ZONES_ROUTE_ID)
            .routeId(ZONES_ROUTE_ID)
            .filter(simple("${body.needsZoneGeometry()}"))
                .setVariable("alert", body())
                .bean("weatherZones", "missing(${body.zones()})")
                .split(body())
                    .setHeader("zoneUrl", body())
                    .setHeader(Exchange.HTTP_URI, body())
                    .setHeader(Exchange.HTTP_METHOD, constant("GET"))
                    .setHeader("User-Agent", simple("${properties:weather-alerts.user-agent}"))
                    .setHeader("Accept", constant("application/geo+json"))
                    .setBody(exchange -> null)
                    .doTry()
                        .to("{{weather-alerts.zone-endpoint}}").id("fetch-weather-zone")
                        .convertBodyTo(String.class)
                        .bean("weatherZones", "store(${header.zoneUrl}, ${body})")
                        .to("micrometer:counter:weather.zones.fetched")
                    .doCatch(Exception.class)
                        // Left out of the alert's area; tried again for the next alert that needs it
                        .log(LoggingLevel.WARN, "Could not fetch zone ${header.zoneUrl}: ${exception.message}")
                        .to("micrometer:counter:weather.zones.failed")
                    .end()
                .end()
                .setBody(variable("alert"))
                .bean("weatherZones", "withZoneGeometry")
            .end();
    }

    /** Sets the variables: alerts active but not saved, and ids saved but no longer active. */
    @SuppressWarnings("unchecked")
    static void compare(Exchange exchange) {
        List<WeatherAlert> active = exchange.getVariable("active", List.class);
        Set<String> saved = new HashSet<>();
        for (Map<String, Object> row : (List<Map<String, Object>>) exchange.getIn().getBody(List.class)) {
            saved.add((String) row.get("id"));
        }
        Set<String> activeIds = new HashSet<>();
        active.forEach(a -> activeIds.add(a.id()));
        exchange.setVariable(NEW, active.stream().filter(a -> !saved.contains(a.id())).toList());
        exchange.setVariable(ENDED, saved.stream().filter(id -> !activeIds.contains(id)).sorted().toList());
    }
}
