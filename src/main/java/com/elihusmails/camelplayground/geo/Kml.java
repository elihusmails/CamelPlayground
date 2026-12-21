package com.elihusmails.camelplayground.geo;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

/** Small helpers shared by the KML documents. */
public final class Kml {

    /** What Google Earth expects a KML document to be served as. */
    public static final String CONTENT_TYPE = "application/vnd.google-earth.kml+xml";

    private static final DateTimeFormatter WHEN =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'UTC'", Locale.ROOT).withZone(ZoneOffset.UTC);

    private Kml() {
    }

    /**
     * Escapes text for the HTML of a placemark's description balloon. The templates
     * then escape the whole description for XML, and Google Earth unescapes it again.
     */
    public static String escapeHtml(String s) {
        return s == null ? "" : s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace("\"", "&quot;");
    }

    /** A time for people to read, such as "2026-12-19 06:03 UTC". */
    public static String readable(Instant instant) {
        return WHEN.format(instant);
    }

    /** A time for people to read in a time zone, such as "2026-12-20 4:26 PM EST". */
    public static String readable(Instant instant, ZoneId zone) {
        return DateTimeFormatter.ofPattern("yyyy-MM-dd h:mm a z", Locale.US).withZone(zone).format(instant);
    }

    /** One KML coordinate, "longitude,latitude", to about a metre. */
    public static String coordinate(double longitude, double latitude) {
        return String.format(Locale.ROOT, "%.5f,%.5f", longitude, latitude);
    }

    /** One KML coordinate with an altitude in metres: "longitude,latitude,altitude". */
    public static String coordinate(double longitude, double latitude, double altitudeMetres) {
        return String.format(Locale.ROOT, "%.5f,%.5f,%.0f", longitude, latitude, altitudeMetres);
    }
}
