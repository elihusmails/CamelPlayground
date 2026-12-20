package com.elihusmails.camelplayground.routes;

import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import com.elihusmails.camelplayground.incidents.Incident;
import com.elihusmails.camelplayground.incidents.IncidentQuery;
import com.elihusmails.camelplayground.incidents.IncidentsKml;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * The open Oneida County 911 incidents over HTTP:
 * <ul>
 *   <li>{@code GET /api/incidents}: JSON, newest first.</li>
 *   <li>{@code GET /api/incidents.kml}: the same as KML, colored by category.</li>
 *   <li>{@code GET /api/incidents/network-link.kml}: a KML NetworkLink that keeps the
 *       KML loaded for the area in view.</li>
 * </ul>
 * All take {@code bbox}, {@code category} and {@code limit}, all optional.
 */
@Component
public class IncidentsRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-incidents";
    public static final String KML_ROUTE_ID = "incidents-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "incident-network-link";

    private static final String PLAIN_ERRORS = "plainErrors";

    /** Parameters come from IncidentQuery.toSqlParameters. */
    static final String FIND_SQL = "sql:"
        + "SELECT * FROM incidents"
        + " WHERE latitude BETWEEN :#south AND :#north"
        + "   AND ((NOT :#crossesAntimeridian AND longitude BETWEEN :#west AND :#east)"
        + "        OR (:#crossesAntimeridian AND (longitude >= :#west OR longitude <= :#east)))"
        + "   AND (CAST(:#category AS VARCHAR(16)) IS NULL OR category = CAST(:#category AS VARCHAR(16)))"
        + " ORDER BY created_at DESC, id"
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
            .get("/incidents")
                .description("Open incidents from the Oneida County (NY) 911 Center's live activity feed, "
                    + "newest first")
                .param().name("bbox").type(RestParamType.query).required(false)
                    .description("Only those in west,south,east,north (degrees)").endParam()
                .param().name("category").type(RestParamType.query).required(false)
                    .allowableValues("POLICE", "FIRE", "MEDICAL", "OTHER")
                    .description("Only those of this kind").endParam()
                .param().name("limit").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(IncidentQuery.DEFAULT_LIMIT))
                    .description("At most this many, 1 to " + IncidentQuery.MAXIMUM_LIMIT).endParam()
                .outType(Incident[].class)
                .responseMessage("200", "The incidents, possibly none")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/incidents.kml")
                .description("The same as /api/incidents, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + KML_ROUTE_ID)
            .get("/incidents/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which keeps /api/incidents.kml loaded "
                    + "for the area in view")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters())
            .to(FIND_SQL)
            .bean(Incident.class, "fromRows");

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters())
            .to(FIND_SQL)
            .bean(Incident.class, "fromRows")
            .bean(IncidentsKml.class, "of")
            .to("freemarker:templates/incidents.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(Kml.CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(exchange -> NetworkLinks.document(exchange, "Oneida County 911 incidents (CamelPlayground)",
                List.of(link(query(exchange.getIn())))))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground-incidents.kml"));
    }

    /** The incidents' network link: the KML for the area in view, every minute, as often as the feed is read. */
    public static NetworkLinks.Link link(IncidentQuery query) {
        return new NetworkLinks.Link("Oneida County 911 incidents",
            "/api/incidents.kml?" + query.filtersAsQueryString(), 60, true);
    }

    static IncidentQuery query(Message in) {
        return IncidentQuery.parse(in.getHeader("bbox", String.class), in.getHeader("category", String.class),
            in.getHeader("limit", String.class));
    }
}
