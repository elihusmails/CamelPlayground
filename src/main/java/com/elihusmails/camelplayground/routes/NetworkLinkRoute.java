package com.elihusmails.camelplayground.routes;

import java.util.List;

import com.elihusmails.camelplayground.earthquakes.EarthquakeQuery;
import com.elihusmails.camelplayground.fires.FireQuery;
import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import com.elihusmails.camelplayground.incidents.IncidentAlertQuery;
import com.elihusmails.camelplayground.incidents.IncidentCountQuery;
import com.elihusmails.camelplayground.incidents.IncidentQuery;
import com.elihusmails.camelplayground.weather.WeatherAlertQuery;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.springframework.stereotype.Component;

/**
 * {@code GET /api/network-link.kml}: every layer in one file for Google Earth Pro.
 * Each layer is a NetworkLink of its own, with its own refresh: the ISS every 5
 * seconds; earthquakes, weather alerts and the three Oneida County 911 layers
 * (incidents, incident alerts and incidents per town per hour) every minute; fires
 * every 10 minutes. All but the ISS and the hourly counts also reload for the area in view. Each can be switched on and off in
 * the Places panel. The layers use their endpoints' default filters; for others,
 * open a layer's own network-link.kml with the parameters it takes.
 */
@Component
public class NetworkLinkRoute extends RouteBuilder {

    public static final String ROUTE_ID = "all-network-links";

    @Override
    public void configure() {
        rest("/api")
            .get("/network-link.kml")
                .description("A KML document with a NetworkLink for each layer: earthquakes, weather alerts, "
                    + "fires, the ISS, and Oneida County 911 incidents, incident alerts and incidents per town per hour")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document of NetworkLinks")
                .to("direct:" + ROUTE_ID);

        from("direct:" + ROUTE_ID)
            .routeId(ROUTE_ID)
            .process(exchange -> NetworkLinks.document(exchange, "CamelPlayground", List.of(
                EarthquakesRestRoute.link(EarthquakeQuery.parse(null, null, null, null)),
                WeatherAlertsRestRoute.link(WeatherAlertQuery.parse(null, null, null)),
                FiresRestRoute.link(FireQuery.parse(null, null, null, null)),
                IssRestRoute.LINK,
                IncidentsRestRoute.link(IncidentQuery.parse(null, null, null)),
                IncidentAlertsRestRoute.link(IncidentAlertQuery.parse(null, null, null)),
                IncidentCountsRestRoute.link(IncidentCountQuery.parse(null, null)))))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground.kml"));
    }
}
