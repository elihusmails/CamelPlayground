package com.elihusmails.camelplayground.geo;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.camel.Exchange;
import org.apache.camel.Message;

/**
 * The model for templates/network-link.kml.ftlx: a KML document holding one or more
 * NetworkLinks. Opened once in Google Earth Pro, each link keeps loading a KML
 * endpoint of this server: every {@code refreshSeconds}, and for a view-based link
 * also a second after the view stops moving, with {@code bbox=west,south,east,north}
 * of the view added to its URL.
 */
public final class NetworkLinks {

    /**
     * @param name           the link's name in Google Earth's Places panel
     * @param path           the KML endpoint, such as "/api/earthquakes.kml?hours=24"
     * @param refreshSeconds how often Google Earth reloads it
     * @param viewBased      true to also reload when the view stops, for the area in view
     */
    public record Link(String name, String path, int refreshSeconds, boolean viewBased) {
    }

    private NetworkLinks() {
    }

    /**
     * Puts the template's model in the body: the document's name and its links, each
     * href pointing back at this server as the client reached it (its Host header,
     * and X-Forwarded-Proto behind a proxy), so a link works on any host and port.
     */
    public static void document(Exchange exchange, String name, List<Link> links) {
        Message in = exchange.getIn();
        String host = in.getHeader("Host", "localhost:8080", String.class);
        String scheme = in.getHeader("X-Forwarded-Proto", "http", String.class);
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("name", name);
        model.put("links", links.stream().map(link -> Map.of(
            "name", link.name(),
            "href", scheme + "://" + host + link.path(),
            "refreshSeconds", link.refreshSeconds(),
            "viewBased", link.viewBased())).toList());
        in.setBody(model);
    }

    /**
     * Sets the headers of a network-link response: KML, as an attachment, so that a
     * browser saves it as a file for Google Earth Pro to open.
     */
    public static void asAttachment(Exchange exchange, String filename) {
        exchange.getIn().setHeader(Exchange.CONTENT_TYPE, Kml.CONTENT_TYPE);
        exchange.getIn().setHeader("Content-Disposition", "attachment; filename=\"" + filename + "\"");
    }
}
