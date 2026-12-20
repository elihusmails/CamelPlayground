package com.elihusmails.camelplayground.incidents;

import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;

/**
 * Builds what templates/incident-counts.kml.ftlx needs: a folder per hour, newest
 * first, with a circle per town at the mean position of its incidents, labelled and
 * sized by how many there were. Each has the hour as its time span, so Google
 * Earth's time slider steps through the hours.
 */
public final class IncidentCountsKml {

    private static final DateTimeFormatter DAY_HOUR =
        DateTimeFormatter.ofPattern("MMM d, h a", Locale.US).withZone(IncidentPageParser.ZONE);
    private static final DateTimeFormatter HOUR =
        DateTimeFormatter.ofPattern("h a z", Locale.US).withZone(IncidentPageParser.ZONE);

    private IncidentCountsKml() {
    }

    public static Map<String, Object> of(List<IncidentCount> counts) {
        Map<Instant, List<Map<String, String>>> byHour = new LinkedHashMap<>();
        long total = 0;
        for (IncidentCount count : counts) {
            byHour.computeIfAbsent(count.windowStart(), h -> new ArrayList<>()).add(placemark(count));
            total += count.count();
        }
        List<Map<String, Object>> folders = new ArrayList<>();
        byHour.forEach((start, placemarks) -> {
            Map<String, Object> folder = new LinkedHashMap<>();
            folder.put("name", DAY_HOUR.format(start) + " to " + HOUR.format(start.plusSeconds(3600))
                + " (" + placemarks.size() + " towns)");
            folder.put("placemarks", placemarks);
            folders.add(folder);
        });
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("folders", folders);
        model.put("description", total + " incidents counted by town and hour, by CamelPlayground's Kafka Streams "
            + "application");
        return model;
    }

    /** Bigger for a busier hour: the area grows with the count. */
    static String scale(long count) {
        return String.format(Locale.ROOT, "%.2f", Math.min(0.6 + 0.35 * Math.sqrt(count), 3.0));
    }

    private static Map<String, String> placemark(IncidentCount count) {
        Map<String, String> p = new LinkedHashMap<>();
        p.put("name", String.valueOf(count.count()));
        p.put("description", "<b>" + Kml.escapeHtml(count.town()) + "</b>: " + count.count()
            + (count.count() == 1 ? " incident" : " incidents") + " created from "
            + Kml.readable(count.windowStart(), IncidentPageParser.ZONE) + " to "
            + Kml.readable(count.windowEnd(), IncidentPageParser.ZONE)
            + "<br/>Shown at the mean position of its incidents");
        p.put("begin", count.windowStart().toString());
        p.put("end", count.windowEnd().toString());
        p.put("scale", scale(count.count()));
        p.put("coordinates", Kml.coordinate(count.longitude(), count.latitude()));
        return p;
    }
}
