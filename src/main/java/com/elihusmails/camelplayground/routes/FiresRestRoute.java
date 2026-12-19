package com.elihusmails.camelplayground.routes;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.fires.FireDetection;
import com.elihusmails.camelplayground.fires.FireQuery;
import com.elihusmails.camelplayground.fires.FiresKml;
import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * The saved fire detections over HTTP:
 * <ul>
 *   <li>{@code GET /api/fires}: JSON, most intense first.</li>
 *   <li>{@code GET /api/fires.kml}: the same as KML, banded by fire radiative power.</li>
 *   <li>{@code GET /api/fires/network-link.kml}: a KML NetworkLink that keeps the KML
 *       loaded for the area in view.</li>
 * </ul>
 * All take {@code bbox}, {@code minFrp}, {@code hours} and {@code limit}, all optional.
 * With thousands of detections a day, a view of the whole globe shows the most
 * intense {@code limit} of them; zoom in for the rest.
 */
@Component
public class FiresRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-fires";
    public static final String KML_ROUTE_ID = "fires-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "fire-network-link";

    private static final String PLAIN_ERRORS = "plainErrors";

    /** Parameters come from FireQuery.toSqlParameters. */
    static final String FIND_SQL = "sql:"
        + "SELECT * FROM fires"
        + " WHERE acquired_at >= :#since"
        + "   AND latitude BETWEEN :#south AND :#north"
        + "   AND ((NOT :#crossesAntimeridian AND longitude BETWEEN :#west AND :#east)"
        + "        OR (:#crossesAntimeridian AND (longitude >= :#west OR longitude <= :#east)))"
        + "   AND (CAST(:#minFrp AS DOUBLE PRECISION) IS NULL OR frp_mw >= CAST(:#minFrp AS DOUBLE PRECISION))"
        + " ORDER BY frp_mw DESC NULLS LAST, acquired_at DESC, id"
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
            .get("/fires")
                .description("Fire detections from NASA FIRMS, most intense first")
                .param().name("bbox").type(RestParamType.query).required(false)
                    .description("Only those in west,south,east,north (degrees)").endParam()
                .param().name("minFrp").type(RestParamType.query).required(false).dataType("number")
                    .description("Only those of at least this fire radiative power, in MW").endParam()
                .param().name("hours").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(FireQuery.DEFAULT_HOURS))
                    .description("Only those in this many past hours, 1 to " + FireQuery.MAXIMUM_HOURS).endParam()
                .param().name("limit").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(FireQuery.DEFAULT_LIMIT))
                    .description("At most this many, 1 to " + FireQuery.MAXIMUM_LIMIT).endParam()
                .outType(FireDetection[].class)
                .responseMessage("200", "The detections, possibly none")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/fires.kml")
                .description("The same as /api/fires, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + KML_ROUTE_ID)
            .get("/fires/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which keeps /api/fires.kml loaded "
                    + "for the area in view")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters(Instant.now()))
            .to(FIND_SQL)
            .bean(FireDetection.class, "fromRows");

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters(Instant.now()))
            .to(FIND_SQL)
            .bean(FireDetection.class, "fromRows")
            .bean(FiresKml.class, "of")
            .to("freemarker:templates/fires.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(Kml.CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(exchange -> NetworkLinks.document(exchange, "NASA FIRMS fires (CamelPlayground)",
                List.of(link(query(exchange.getIn())))))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground-fires.kml"));
    }

    /**
     * The fires' network link: the KML for the area in view, every 10 minutes (FIRMS
     * adds detections as satellites pass over, a few times an hour).
     */
    public static NetworkLinks.Link link(FireQuery query) {
        return new NetworkLinks.Link("NASA FIRMS fires", "/api/fires.kml?" + query.filtersAsQueryString(), 600, true);
    }

    static FireQuery query(Message in) {
        return FireQuery.parse(in.getHeader("bbox", String.class), in.getHeader("minFrp", String.class),
            in.getHeader("hours", String.class), in.getHeader("limit", String.class));
    }
}
