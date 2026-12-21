package com.elihusmails.camelplayground.routes;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import com.elihusmails.camelplayground.incidents.IncidentAlert;
import com.elihusmails.camelplayground.incidents.IncidentAlertQuery;
import com.elihusmails.camelplayground.incidents.IncidentAlertsKml;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * The alerts IncidentAlertRoute raised, over HTTP:
 * <ul>
 *   <li>{@code GET /api/incident-alerts}: JSON, newest first, open or closed since.</li>
 *   <li>{@code GET /api/incident-alerts.kml}: the same as KML, open ones in red.</li>
 *   <li>{@code GET /api/incident-alerts/network-link.kml}: a KML NetworkLink that
 *       keeps the KML loaded for the area in view.</li>
 * </ul>
 * All take {@code bbox}, {@code hours} and {@code limit}, all optional.
 */
@Component
public class IncidentAlertsRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-incident-alerts";
    public static final String KML_ROUTE_ID = "incident-alerts-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "incident-alert-network-link";

    private static final String PLAIN_ERRORS = "plainErrors";

    /** Parameters come from IncidentAlertQuery.toSqlParameters. */
    static final String FIND_SQL = "sql:"
        + "SELECT * FROM incident_alerts"
        + " WHERE raised_at >= :#since"
        + "   AND latitude BETWEEN :#south AND :#north"
        + "   AND ((NOT :#crossesAntimeridian AND longitude BETWEEN :#west AND :#east)"
        + "        OR (:#crossesAntimeridian AND (longitude >= :#west OR longitude <= :#east)))"
        + " ORDER BY raised_at DESC, id"
        + " LIMIT :#limit";

    @Override
    public void configure() {
        onException(IllegalArgumentException.class)
            .handled(true)
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
            .setBody(exchange -> Map.of("error", exchange.getProperty(Exchange.EXCEPTION_CAUGHT,
                Exception.class).getMessage()))
            .filter(exchangeProperty(PLAIN_ERRORS).isEqualTo(true))
                .setBody(simple("${body[error]}"))
                .setHeader(Exchange.CONTENT_TYPE, constant("text/plain"))
            .end();

        rest("/api")
            .get("/incident-alerts")
                .description("Alerts raised for serious Oneida County 911 incidents by a second consumer group "
                    + "on the incidents topic, newest first, open or closed since")
                .param().name("bbox").type(RestParamType.query).required(false)
                    .description("Only those in west,south,east,north (degrees)").endParam()
                .param().name("hours").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(IncidentAlertQuery.DEFAULT_HOURS))
                    .description("Only those raised in this many past hours, 1 to "
                        + IncidentAlertQuery.MAXIMUM_HOURS).endParam()
                .param().name("limit").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(IncidentAlertQuery.DEFAULT_LIMIT))
                    .description("At most this many, 1 to " + IncidentAlertQuery.MAXIMUM_LIMIT).endParam()
                .outType(IncidentAlert[].class)
                .responseMessage("200", "The alerts, possibly none")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/incident-alerts.kml")
                .description("The same as /api/incident-alerts, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + KML_ROUTE_ID)
            .get("/incident-alerts/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which keeps /api/incident-alerts.kml loaded "
                    + "for the area in view")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters(Instant.now()))
            .to(FIND_SQL)
            .bean(IncidentAlert.class, "fromRows");

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters(Instant.now()))
            .to(FIND_SQL)
            .bean(IncidentAlert.class, "fromRows")
            .bean(IncidentAlertsKml.class, "of")
            .to("freemarker:templates/incident-alerts.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(Kml.CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(exchange -> NetworkLinks.document(exchange, "Oneida County incident alerts (CamelPlayground)",
                List.of(link(query(exchange.getIn())))))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground-incident-alerts.kml"));
    }

    /** The alerts' network link: the KML for the area in view, every minute. */
    public static NetworkLinks.Link link(IncidentAlertQuery query) {
        return new NetworkLinks.Link("Oneida County incident alerts",
            "/api/incident-alerts.kml?" + query.filtersAsQueryString(), 60, true);
    }

    static IncidentAlertQuery query(Message in) {
        return IncidentAlertQuery.parse(in.getHeader("bbox", String.class), in.getHeader("hours", String.class),
            in.getHeader("limit", String.class));
    }
}
