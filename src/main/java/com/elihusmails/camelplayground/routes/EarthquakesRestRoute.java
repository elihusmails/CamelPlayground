package com.elihusmails.camelplayground.routes;

import java.time.Instant;
import java.util.Map;

import com.elihusmails.camelplayground.earthquakes.Earthquake;
import com.elihusmails.camelplayground.earthquakes.EarthquakeQuery;
import com.elihusmails.camelplayground.earthquakes.KmlDocument;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * The saved earthquakes over HTTP, for Google Earth and anything else:
 * <ul>
 *   <li>{@code GET /api/earthquakes}: JSON, newest first.</li>
 *   <li>{@code GET /api/earthquakes.kml}: the same, as KML, grouped into magnitude bands.</li>
 *   <li>{@code GET /api/earthquakes/network-link.kml}: a KML NetworkLink to open in
 *       Google Earth Pro once; it then fetches /api/earthquakes.kml for the area in
 *       view every minute, and whenever the view stops moving.</li>
 * </ul>
 * All three take {@code bbox} (west,south,east,north), {@code minMagnitude},
 * {@code hours} and {@code limit}, all optional (see EarthquakeQuery). The network
 * link passes the last three on, and Google Earth adds bbox.
 *
 * The REST configuration (platform-http, JSON binding, the OpenAPI document) is
 * QuotesRestRoute's, as there is one per CamelContext; the KML endpoints switch
 * binding off, as their bodies are XML from FreeMarker templates.
 */
@Component
public class EarthquakesRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-earthquakes";
    public static final String KML_ROUTE_ID = "earthquakes-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "earthquake-network-link";

    public static final String KML_CONTENT_TYPE = "application/vnd.google-earth.kml+xml";

    /** Exchange property: errors from this route are plain text, not JSON. */
    private static final String PLAIN_ERRORS = "plainErrors";

    /** Parameters come from EarthquakeQuery.toSqlParameters. */
    static final String FIND_SQL = "sql:"
        + "SELECT id, magnitude, magnitude_type, place, occurred_at, updated_at, longitude, latitude,"
        + "       depth_km, status, event_type, url, alert, tsunami"
        + "  FROM earthquakes"
        + " WHERE occurred_at >= :#since"
        + "   AND latitude BETWEEN :#south AND :#north"
        // An area across the antimeridian is two ranges: west..180 and -180..east
        + "   AND ((NOT :#crossesAntimeridian AND longitude BETWEEN :#west AND :#east)"
        + "        OR (:#crossesAntimeridian AND (longitude >= :#west OR longitude <= :#east)))"
        + "   AND (CAST(:#minMagnitude AS DOUBLE PRECISION) IS NULL"
        + "        OR magnitude >= CAST(:#minMagnitude AS DOUBLE PRECISION))"
        + " ORDER BY occurred_at DESC, id"
        + " LIMIT :#limit";

    @Override
    public void configure() {
        // A bad parameter: 400 with what was wrong, as JSON, or as text for the KML endpoints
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
            .get("/earthquakes")
                .description("Saved earthquakes, newest first")
                .param().name("bbox").type(RestParamType.query).required(false)
                    .description("Only those in west,south,east,north (degrees)").endParam()
                .param().name("minMagnitude").type(RestParamType.query).required(false)
                    .dataType("number").description("Only those of at least this magnitude").endParam()
                .param().name("hours").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(EarthquakeQuery.DEFAULT_HOURS))
                    .description("Only those in this many past hours, 1 to " + EarthquakeQuery.MAXIMUM_HOURS)
                    .endParam()
                .param().name("limit").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(EarthquakeQuery.DEFAULT_LIMIT))
                    .description("At most this many, 1 to " + EarthquakeQuery.MAXIMUM_LIMIT).endParam()
                .outType(Earthquake[].class)
                .responseMessage("200", "The earthquakes, possibly none")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/earthquakes.kml")
                .description("The same as /api/earthquakes, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(KML_CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + KML_ROUTE_ID)
            .get("/earthquakes/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which keeps /api/earthquakes.kml "
                    + "loaded for the area in view")
                .bindingMode(RestBindingMode.off)
                .produces(KML_CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .process(EarthquakesRestRoute::queryFromParameters)
            .to(FIND_SQL)
            .bean(Earthquake.class, "fromRows");

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(EarthquakesRestRoute::queryFromParameters)
            .to(FIND_SQL)
            .bean(Earthquake.class, "fromRows")
            .bean(KmlDocument.class, "of")
            .to("freemarker:templates/earthquakes.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(KML_CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(EarthquakesRestRoute::networkLinkHref)
            .to("freemarker:templates/network-link.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(KML_CONTENT_TYPE))
            // Browsers save it as a file, which Google Earth Pro opens
            .setHeader("Content-Disposition",
                constant("attachment; filename=\"camel-playground-earthquakes.kml\""));
    }

    /** Reads the query parameters (which arrive as headers) into the SQL's parameters. */
    static void queryFromParameters(Exchange exchange) {
        exchange.getIn().setBody(query(exchange.getIn()).toSqlParameters(Instant.now()));
    }

    /**
     * The NetworkLink's href: this server's /api/earthquakes.kml, as the client reached
     * it (its Host header), with the filters it was given.
     */
    static void networkLinkHref(Exchange exchange) {
        Message in = exchange.getIn();
        String host = in.getHeader("Host", "localhost:8080", String.class);
        String scheme = in.getHeader("X-Forwarded-Proto", "http", String.class);
        String href = scheme + "://" + host + "/api/earthquakes.kml?" + query(in).filtersAsQueryString();
        exchange.getIn().setBody(Map.of("href", href));
    }

    private static EarthquakeQuery query(Message in) {
        return EarthquakeQuery.parse(in.getHeader("bbox", String.class), in.getHeader("minMagnitude", String.class),
            in.getHeader("hours", String.class), in.getHeader("limit", String.class));
    }
}
