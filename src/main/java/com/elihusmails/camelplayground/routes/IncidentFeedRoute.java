package com.elihusmails.camelplayground.routes;

import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.elihusmails.camelplayground.incidents.Incident;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.component.jackson3.JacksonDataFormat;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.micrometer.MicrometerConstants;
import org.springframework.stereotype.Component;

/**
 * Producer side of the incidents pipeline. Every minute, as often as the page offers
 * to refresh itself, it GETs the Oneida County 911 Center's live activity feed,
 * reads the open incidents from its table, and compares them with the ones saved:
 * <ul>
 *   <li>An incident not saved yet, or saved with different details (more agencies
 *       sent, a new type), is published to the incidents topic, keyed by its id.</li>
 *   <li>A saved incident no longer listed has closed: it is published as a tombstone.</li>
 * </ul>
 * The same design as the weather alerts' (see WeatherAlertFeedRoute): the topic is
 * compacted, so it holds each open incident's latest details. Three consumer groups
 * read it, each at its own pace and offsets: PersistIncidentRoute saves incidents,
 * IncidentAlertRoute raises alerts, and IncidentCounts counts them with Kafka Streams.
 *
 * New ones are published oldest first: Kafka Streams counts by event time, and a
 * batch in time order keeps the newest from closing the window of an older one.
 * Only the page is fetched; the site's robots.txt asks automated clients to keep
 * away from its /_incidents endpoint.
 */
@Component
public class IncidentFeedRoute extends RouteBuilder {

    public static final String ROUTE_ID = "incident-feed";

    /** Variables: the incidents to publish, and the ids of the ones that closed. */
    private static final String CHANGED = "changedIncidents";
    private static final String ENDED = "endedIncidents";

    @Override
    public void configure() {
        from("timer:incidents?period={{incidents.period:60000}}&delay={{incidents.delay:5000}}")
            .routeId(ROUTE_ID)
            .autoStartup("{{incidents.enabled:true}}")
            .setHeader(Exchange.HTTP_METHOD, constant("GET"))
            .setHeader("User-Agent", simple("${properties:incidents.user-agent}"))
            .to("{{incidents.url}}").id("fetch-incidents")
            .convertBodyTo(String.class)
            .removeHeaders("*")
            .bean("incidentPageParser", "parse")
            .filter(simple("${body.skipped()} > 0"))
                .setHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT, simple("${body.skipped()}"))
                .to("micrometer:counter:incidents.skipped")
                .removeHeader(MicrometerConstants.HEADER_COUNTER_INCREMENT)
            .end()
            .setVariable("active", simple("${body.incidents()}"))
            .to("sql:SELECT * FROM incidents").id("saved-incidents")
            .process(IncidentFeedRoute::compare)
            .log("${variable.active.size()} open incidents: ${variable." + CHANGED + ".size()} new or changed, "
                + "${variable." + ENDED + ".size()} closed")
            .split(variable(ENDED))
                .setHeader(KafkaConstants.KEY, body())
                .setBody(exchange -> null)
                .to("{{incidents.publish-uri}}").id("publish-incident-tombstone")
                .to("micrometer:counter:incidents.ended")
            .end()
            .split(variable(CHANGED))
                .setHeader(KafkaConstants.KEY, simple("${body.id()}"))
                .marshal(new JacksonDataFormat(Incident.class))
                .to("{{incidents.publish-uri}}").id("publish-incident")
                .to("micrometer:counter:incidents.published")
            .end();
    }

    /**
     * Sets the variables: incidents listed but not saved as they are (oldest first),
     * and ids saved but no longer listed.
     */
    @SuppressWarnings("unchecked")
    static void compare(Exchange exchange) {
        List<Incident> active = exchange.getVariable("active", List.class);
        List<Map<String, Object>> rows = exchange.getIn().getBody(List.class);
        Map<String, Incident> saved = new HashMap<>();
        for (Incident incident : Incident.fromRows(rows)) {
            saved.put(incident.id(), incident);
        }
        Set<String> activeIds = new HashSet<>();
        active.forEach(i -> activeIds.add(i.id()));
        exchange.setVariable(CHANGED, active.stream()
            .filter(i -> !i.equals(saved.get(i.id())))
            .sorted(Comparator.comparing(Incident::createdAt).thenComparing(Incident::id))
            .toList());
        exchange.setVariable(ENDED, saved.keySet().stream().filter(id -> !activeIds.contains(id)).sorted().toList());
    }
}
