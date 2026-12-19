package com.elihusmails.camelplayground.earthquakes;

import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Builds what templates/earthquakes.kml.ftlx needs: the earthquakes grouped into
 * magnitude bands, each a KML Folder with its own Style, with every value already
 * formatted as text, so the template only lays them out (and FreeMarker escapes
 * them for XML).
 *
 * In Google Earth each band is a folder in the Places panel, named with its range
 * and count, so the panel works as the legend, and a band can be switched off with
 * its checkbox. Magnitude is shown twice over: a single-hue scale, light (small)
 * to dark (large), and the marker's size. Only M 4.5 and over are labelled.
 */
public final class KmlDocument {

    /**
     * Magnitude bands, largest first. Colors are KML's aabbggrr: for example
     * ff042d8c is the RGB color #8c2d04.
     */
    enum Band {
        MAJOR("M 6 and over", 6.0, "ff042d8c", "2.0", "1.0"),
        STRONG("M 4.5 to 6", 4.5, "ff0148d9", "1.5", "0.9"),
        LIGHT("M 2.5 to 4.5", 2.5, "ff1369f1", "1.1", "0"),
        MINOR("Under M 2.5", Double.NEGATIVE_INFINITY, "ff6baefd", "0.8", "0"),
        UNKNOWN("Magnitude not known yet", Double.NaN, "ff9c9c9c", "0.6", "0");

        final String title;
        final double from;
        final String color;
        final String scale;
        final String labelScale;

        Band(String title, double from, String color, String scale, String labelScale) {
            this.title = title;
            this.from = from;
            this.color = color;
            this.scale = scale;
            this.labelScale = labelScale;
        }

        static Band of(Double magnitude) {
            if (magnitude == null) {
                return UNKNOWN;
            }
            for (Band band : values()) {
                if (band != UNKNOWN && magnitude >= band.from) {
                    return band;
                }
            }
            return MINOR;
        }

        String styleId() {
            return "magnitude-" + name().toLowerCase(Locale.ROOT);
        }
    }

    private static final DateTimeFormatter WHEN =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm 'UTC'", Locale.ROOT).withZone(ZoneOffset.UTC);

    private KmlDocument() {
    }

    /** The template's model: {@code bands}, each with its placemarks, and {@code description}. */
    public static Map<String, Object> of(List<Earthquake> quakes) {
        Map<Band, List<Map<String, String>>> placemarks = new LinkedHashMap<>();
        for (Band band : Band.values()) {
            placemarks.put(band, new ArrayList<>());
        }
        for (Earthquake quake : quakes) {
            placemarks.get(Band.of(quake.magnitude())).add(placemark(quake));
        }

        List<Map<String, Object>> bands = new ArrayList<>();
        for (Band band : Band.values()) {
            Map<String, Object> b = new LinkedHashMap<>();
            b.put("styleId", band.styleId());
            b.put("name", band.title + " (" + placemarks.get(band).size() + ")");
            b.put("color", band.color);
            b.put("scale", band.scale);
            b.put("labelScale", band.labelScale);
            b.put("placemarks", placemarks.get(band));
            bands.add(b);
        }

        Map<String, Object> model = new LinkedHashMap<>();
        model.put("bands", bands);
        model.put("description", quakes.size() + " earthquakes in view, from the USGS feed via CamelPlayground");
        return model;
    }

    private static Map<String, String> placemark(Earthquake quake) {
        Map<String, String> p = new LinkedHashMap<>();
        String magnitude = quake.magnitude() == null ? "?" : String.format(Locale.ROOT, "%.1f", quake.magnitude());
        p.put("name", "M " + magnitude);
        // KML renders a description as HTML; the template escapes it for XML, and
        // Google Earth unescapes it again
        StringBuilder html = new StringBuilder()
            .append("<b>M ").append(magnitude)
            .append(quake.magnitudeType() == null ? "" : " " + quake.magnitudeType()).append("</b> ")
            .append(escapeHtml(quake.place() == null ? "" : quake.place())).append("<br/>")
            .append(WHEN.format(quake.time()));
        if (quake.depthKm() != null) {
            html.append(String.format(Locale.ROOT, ", %.1f km deep", quake.depthKm()));
        }
        if (quake.status() != null) {
            html.append(", ").append(escapeHtml(quake.status()));
        }
        if (quake.tsunami()) {
            html.append("<br/><b>Tsunami message issued</b>");
        }
        if (quake.url() != null) {
            html.append("<br/><a href=\"").append(escapeHtml(quake.url())).append("\">USGS event page</a>");
        }
        p.put("description", html.toString());
        p.put("when", quake.time().toString());
        p.put("coordinates", String.format(Locale.ROOT, "%.5f,%.5f", quake.longitude(), quake.latitude()));
        return p;
    }

    private static String escapeHtml(String s) {
        return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;");
    }
}
