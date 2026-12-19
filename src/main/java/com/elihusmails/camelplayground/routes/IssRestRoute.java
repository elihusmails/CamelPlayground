package com.elihusmails.camelplayground.routes;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;
import com.elihusmails.camelplayground.geo.NetworkLinks;
import com.elihusmails.camelplayground.iss.IssKml;
import com.elihusmails.camelplayground.iss.IssTrack;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.springframework.stereotype.Component;

/**
 * The ISS over HTTP, from the in-memory IssTrack:
 * <ul>
 *   <li>{@code GET /api/iss}: JSON, the current position and the track, oldest first.</li>
 *   <li>{@code GET /api/iss.kml}: the same as KML, the station at its real height.</li>
 *   <li>{@code GET /api/iss/network-link.kml}: a KML NetworkLink that reloads it every 5 seconds.</li>
 * </ul>
 */
@Component
public class IssRestRoute extends RouteBuilder {

    public static final String JSON_ROUTE_ID = "iss-json";
    public static final String KML_ROUTE_ID = "iss-kml";
    public static final String NETWORK_LINK_ROUTE_ID = "iss-network-link";

    /** The ISS's network link: its KML every 5 seconds, as often as positions arrive. */
    public static final NetworkLinks.Link LINK =
        new NetworkLinks.Link("International Space Station", "/api/iss.kml", 5, false);

    private final IssTrack track;

    public IssRestRoute(IssTrack track) {
        this.track = track;
    }

    @Override
    public void configure() {
        rest("/api")
            .get("/iss")
                .description("Where the ISS is, and its track over about the last orbit, oldest first. "
                    + "current is null until the first position arrives")
                .responseMessage("200", "The position and track")
                .to("direct:" + JSON_ROUTE_ID)
            .get("/iss.kml")
                .description("The same as /api/iss, as KML for Google Earth")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML document")
                .to("direct:" + KML_ROUTE_ID)
            .get("/iss/network-link.kml")
                .description("A KML NetworkLink for Google Earth Pro, which reloads /api/iss.kml every 5 seconds")
                .bindingMode(RestBindingMode.off)
                .produces(Kml.CONTENT_TYPE)
                .responseMessage("200", "A KML NetworkLink")
                .to("direct:" + NETWORK_LINK_ROUTE_ID);

        from("direct:" + JSON_ROUTE_ID)
            .routeId(JSON_ROUTE_ID)
            .process(exchange -> {
                Map<String, Object> body = new LinkedHashMap<>();
                body.put("current", track.current().orElse(null));
                body.put("track", track.positions());
                exchange.getIn().setBody(body);
            });

        from("direct:" + KML_ROUTE_ID)
            .routeId(KML_ROUTE_ID)
            .setBody(exchange -> IssKml.of(track.positions()))
            .to("freemarker:templates/iss.kml.ftlx")
            .setHeader(Exchange.CONTENT_TYPE, constant(Kml.CONTENT_TYPE));

        from("direct:" + NETWORK_LINK_ROUTE_ID)
            .routeId(NETWORK_LINK_ROUTE_ID)
            .process(exchange -> NetworkLinks.document(exchange, "International Space Station (CamelPlayground)",
                List.of(LINK)))
            .to("freemarker:templates/network-link.kml.ftlx")
            .process(exchange -> NetworkLinks.asAttachment(exchange, "camel-playground-iss.kml"));
    }
}
