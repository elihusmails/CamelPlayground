package com.elihusmails.camelplayground.fires;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;

/**
 * Builds what templates/fires.kml.ftlx needs: the detections in one folder per band
 * of fire radiative power, each band a step on a single yellow-to-dark-red scale,
 * and larger as it gets more intense. Each has its time, for the time slider.
 */
public final class FiresKml {

    /** Bands of fire radiative power, most intense first. Colors are KML's aabbggrr. */
    enum Band {
        EXTREME("100 MW and over", 100, "ff00008b", "1.1"),
        HIGH("20 to 100 MW", 20, "ff0030dc", "0.85"),
        MODERATE("5 to 20 MW", 5, "ff0080f8", "0.65"),
        LOW("Under 5 MW", Double.NEGATIVE_INFINITY, "ff50d0ff", "0.5");

        final String title;
        final double from;
        final String color;
        final String scale;

        Band(String title, double from, String color, String scale) {
            this.title = title;
            this.from = from;
            this.color = color;
            this.scale = scale;
        }

        static Band of(Double frp) {
            for (Band band : values()) {
                if (frp != null && frp >= band.from) {
                    return band;
                }
            }
            return LOW;
        }
    }

    private FiresKml() {
    }

    public static Map<String, Object> of(List<FireDetection> fires) {
        Map<Band, List<Map<String, String>>> placemarks = new EnumMap<>(Band.class);
        for (Band band : Band.values()) {
            placemarks.put(band, new ArrayList<>());
        }
        fires.forEach(f -> placemarks.get(Band.of(f.frpMw())).add(placemark(f)));

        List<Map<String, Object>> bands = new ArrayList<>();
        for (Band band : Band.values()) {
            Map<String, Object> b = new LinkedHashMap<>();
            b.put("styleId", "frp-" + band.name().toLowerCase(Locale.ROOT));
            b.put("name", band.title + " (" + placemarks.get(band).size() + ")");
            b.put("color", band.color);
            b.put("scale", band.scale);
            b.put("placemarks", placemarks.get(band));
            bands.add(b);
        }
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("bands", bands);
        model.put("description", fires.size() + " fire detections in view, from NASA FIRMS via CamelPlayground");
        return model;
    }

    private static Map<String, String> placemark(FireDetection fire) {
        String frp = fire.frpMw() == null ? "?" : String.format(Locale.ROOT, "%.1f", fire.frpMw());
        StringBuilder html = new StringBuilder()
            .append("<b>").append(frp).append(" MW</b> fire radiative power<br/>")
            .append(Kml.readable(fire.acquiredAt())).append(", ")
            .append("D".equals(fire.dayNight()) ? "by day" : "N".equals(fire.dayNight()) ? "by night" : "")
            .append("<br/>").append(Kml.escapeHtml(fire.instrument())).append(" on satellite ")
            .append(Kml.escapeHtml(fire.satellite()));
        if (fire.confidence() != null) {
            html.append(", confidence ").append(Kml.escapeHtml(fire.confidence()));
        }
        if (fire.brightnessK() != null) {
            html.append(String.format(Locale.ROOT, "<br/>Brightness %.1f K", fire.brightnessK()));
        }
        Map<String, String> p = new LinkedHashMap<>();
        p.put("description", html.toString());
        p.put("when", fire.acquiredAt().toString());
        p.put("coordinates", Kml.coordinate(fire.longitude(), fire.latitude()));
        return p;
    }
}
