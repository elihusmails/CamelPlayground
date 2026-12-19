package com.elihusmails.camelplayground.routes;

import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import com.elihusmails.camelplayground.weather.WeatherAlert;
import com.elihusmails.camelplayground.weather.WeatherAlertQuery;
import com.elihusmails.camelplayground.weather.WeatherAlertsKml;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * The active weather alerts over HTTP:
 * <ul>
 *   <li>{@code GET /api/weather-alerts}: JSON, most severe first, each with its area as GeoJSON.</li>
 *   <li>{@code GET /api/weather-alerts.kml}: the areas as KML, filled by severity.</li>
 *   <li>{@code GET /api/weather-alerts/network-link.kml}: a KML NetworkLink that keeps the
 *       KML loaded for the area in view.</li>
 * </ul>
 * All take {@code bbox}, {@code minSeverity} and {@code limit}, all optional.
 */
@Component
public class WeatherAlertsRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-weather-alerts";
    public static final String KML_ROUTE_ID = "weather-alerts-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "weather-alert-network-link";

    private static final String PLAIN_ERRORS = "plainErrors";
    private static final String RANK = "CASE severity WHEN 'Extreme' THEN 4 WHEN 'Severe' THEN 3"
        + " WHEN 'Moderate' THEN 2 WHEN 'Minor' THEN 1 ELSE 0 END";

    /** Parameters come from WeatherAlertQuery.toSqlParameters. */
    static final String FIND_SQL = "sql:"
        + "SELECT * FROM weather_alerts"
        + " WHERE (:#world OR (west IS NOT NULL"
        + "        AND south <= :#north AND north >= :#south"
        // Boxes overlap; a view across the antimeridian is two longitude ranges
        + "        AND ((NOT :#crossesAntimeridian AND west <= :#east AND east >= :#west)"
        + "             OR (:#crossesAntimeridian AND (east >= :#west OR west <= :#east)))))"
        + "   AND " + RANK + " >= :#minRank"
        + " ORDER BY " + RANK + " DESC, sent DESC, id"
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
            .get("/weather-alerts")
                .description("Active NWS weather alerts, most severe first, each with its area as GeoJSON "
                    + "(made from its forecast zones when the NWS sent no polygon)")
                .param().name("bbox").type(RestParamType.query).required(false)
                    .description("Only those whose area overlaps west,south,east,north (degrees)").endParam()
                .param().name("minSeverity").type(RestParamType.query).required(false)
                    .allowableValues("Extreme", "Severe", "Moderate", "Minor", "Unknown")
                    .description("Only those at least this severe").endParam()
                .param().name("limit").type(RestParamType.query).required(false).dataType("integer")
                    .defaultValue(String.valueOf(WeatherAlertQuery.DEFAULT_LIMIT))
                    .description("At most this many, 1 to " + WeatherAlertQuery.MAXIMUM_LIMIT).endParam()
                .outType(WeatherAlert[].class)
                .responseMessage("200", "The alerts, possibly none")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/weather-alerts.kml")
                .description("The same as /api/weather-alerts, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .responseMessage("400", "A bad parameter")
                .to("direct:" + KML_ROUTE_ID)
            .get("/weather-alerts/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which keeps /api/weather-alerts.kml "
                    + "loaded for the area in view")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters())
            .to(FIND_SQL)
            .bean(WeatherAlert.class, "fromRows");

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .setBody(exchange -> query(exchange.getIn()).toSqlParameters())
            .to(FIND_SQL)
            .bean(WeatherAlert.class, "fromRows")
            .bean(WeatherAlertsKml.class, "of")
            .to("freemarker:templates/weather-alerts.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(Kml.CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .setProperty(PLAIN_ERRORS, constant(true))
            .process(exchange -> NetworkLinks.document(exchange, "NWS weather alerts (CamelPlayground)",
                List.of(link(query(exchange.getIn())))))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground-weather-alerts.kml"));
    }

    /** The alerts' network link: the KML for the area in view, every minute, as often as the feed is read. */
    public static NetworkLinks.Link link(WeatherAlertQuery query) {
        return new NetworkLinks.Link("NWS weather alerts", "/api/weather-alerts.kml?" + query.filtersAsQueryString(),
            60, true);
    }

    static WeatherAlertQuery query(Message in) {
        return WeatherAlertQuery.parse(in.getHeader("bbox", String.class), in.getHeader("minSeverity", String.class),
            in.getHeader("limit", String.class));
    }
}
