package com.elihusmails.camelplayground.routes;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import com.elihusmails.camelplayground.incidents.IncidentCount;
import com.elihusmails.camelplayground.incidents.IncidentCountQuery;
import com.elihusmails.camelplayground.incidents.IncidentCounts;
import com.elihusmails.camelplayground.incidents.IncidentCountsKml;
import com.elihusmails.camelplayground.incidents.IncidentCountsNotReadyException;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * Incidents per town per hour, read straight from the Kafka Streams state store
 * (see IncidentCounts), over HTTP:
 * <ul>
 *   <li>{@code GET /api/incident-counts}: JSON, newest hour first, busiest town first.</li>
 *   <li>{@code GET /api/incident-counts.kml}: the same as KML, a circle per town and hour.</li>
 *   <li>{@code GET /api/incident-counts/network-link.kml}: a KML NetworkLink that keeps it loaded.</li>
 * </ul>
 * All take {@code hours}; the first two also {@code town}. While Kafka Streams is
 * starting or rebalancing they answer 503.
 */
@Component
public class IncidentCountsRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-incident-counts";
    public static final String KML_ROUTE_ID = "incident-counts-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "incident-count-network-link";

    private static final String PLAIN_ERRORS = "plainErrors";

    private final IncidentCounts counts;

    public IncidentCountsRestRoute(IncidentCounts counts) {
        this.counts = counts;
    }

    @Override
    public void configure() {
        onException(IllegalArgumentException.class)
            .handled(true)
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
            .setBody(exchange -> error(exchange))
            .filter(exchangeProperty(PLAIN_ERRORS).isEqualTo(true))
                .setBody(simple("${body[error]}"))
                .setHeader(Exchange.CONTENT_TYPE, constant("text/plain"))
            .end();
        onException(IncidentCountsNotReadyException.class)
            .handled(true)
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(503))
            .setHeader("Retry-After", constant("5"))
            .setBody(exchange -> error(exchange))
            .filter(exchangeProperty(PLAIN_ERRORS).isEqualTo(true))
                .setBody(simple("${body[error]}"))
                .setHeader(Exchange.CONTENT_TYPE, constant("text/plain"))
            .end();

        rest("/api")
            .get("/incident-counts")
                .description("Oneida County 911 incidents created per town per hour, counted by a Kafka Streams "
                    + "windowed aggregation and read from its state store, newest hour first")
                .param().name("hours").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(IncidentCountQuery.DEFAULT_HOURS))
                    .description("The past hours to show, counting the current one, 1 to "
                        + IncidentCountQuery.MAXIMUM_HOURS).endParam()
                .param().name("town").type(RestParamType.query).required(false)
                    .description("Only this town, such as UTICA (case ignored)").endParam()
                .outType(IncidentCount[].class)
                .responseMessage("200", "The counts, possibly none")
                .responseMessage("400", "A bad parameter")
                .responseMessage("503", "Kafka Streams is starting or rebalancing; try again")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/incident-counts.kml")
                .description("The same as /api/incident-counts, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .responseMessage("400", "A bad parameter")
                .responseMessage("503", "Kafka Streams is starting or rebalancing; try again")
                .to("direct:" + KML_ROUTE_ID)
            .get("/incident-counts/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which keeps /api/incident-counts.kml loaded")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .setBody(exchange -> counts.find(query(exchange.getIn()), Instant.now()));

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .setBody(exchange -> IncidentCountsKml.of(counts.find(query(exchange.getIn()), Instant.now())))
            .to("freemarker:templates/incident-counts.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(Kml.CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(exchange -> NetworkLinks.document(exchange,
                "Oneida County incidents per town per hour (CamelPlayground)", List.of(link(query(exchange.getIn())))))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground-incident-counts.kml"));
    }

    /**
     * The counts' network link: every minute. Not view-based: the counts are for the
     * whole county, a few dozen circles at most.
     */
    public static NetworkLinks.Link link(IncidentCountQuery query) {
        return new NetworkLinks.Link("Oneida County incidents per town per hour",
            "/api/incident-counts.kml?" + query.filtersAsQueryString(), 60, false);
    }

    static IncidentCountQuery query(Message in) {
        return IncidentCountQuery.parse(in.getHeader("hours", String.class), in.getHeader("town", String.class));
    }

    private static Map<String, String> error(Exchange exchange) {
        return Map.of("error", exchange.getProperty(Exchange.EXCEPTION_CAUGHT, Exception.class).getMessage());
    }
}
