package com.elihusmails.camelplayground.weather;

import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Areas;
import com.elihusmails.camelplayground.geo.GeoJson;
import com.elihusmails.camelplayground.geo.Kml;
import org.locationtech.jts.geom.Geometry;

/**
 * Builds what templates/weather-alerts.kml.ftlx needs: the alerts' areas, filled
 * by severity, in one folder per severity (the Places panel is then the legend,
 * and each level can be switched off). Each has a time span from when it takes
 * effect to when it ends, for Google Earth's time slider. Alerts with no area are
 * left out: there is nothing to draw.
 */
public final class WeatherAlertsKml {

    private WeatherAlertsKml() {
    }

    public static Map<String, Object> of(List<WeatherAlert> alerts) {
        Map<Severity, List<Map<String, Object>>> bySeverity = new EnumMap<>(Severity.class);
        for (Severity s : Severity.values()) {
            bySeverity.put(s, new ArrayList<>());
        }
        int drawn = 0;
        for (WeatherAlert alert : alerts) {
            Geometry area = GeoJson.toGeometry(alert.geometry());
            if (area != null) {
                bySeverity.get(Severity.of(alert.severity())).add(placemark(alert, area));
                drawn++;
            }
        }

        List<Map<String, Object>> folders = new ArrayList<>();
        for (Severity s : Severity.values()) {
            Map<String, Object> folder = new LinkedHashMap<>();
            folder.put("styleId", s.styleId());
            folder.put("name", s.label + " (" + bySeverity.get(s).size() + ")");
            folder.put("lineColor", s.lineColor);
            folder.put("fillColor", s.fillColor);
            folder.put("placemarks", bySeverity.get(s));
            folders.add(folder);
        }
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("folders", folders);
        model.put("description", drawn + " active weather alerts in view, from the National Weather Service "
            + "via CamelPlayground" + (drawn < alerts.size() ? "; " + (alerts.size() - drawn)
            + " more have no area yet" : ""));
        return model;
    }

    private static Map<String, Object> placemark(WeatherAlert alert, Geometry area) {
        StringBuilder html = new StringBuilder()
            .append("<b>").append(Kml.escapeHtml(alert.headline() != null ? alert.headline() : alert.event()))
            .append("</b><br/>").append(Kml.escapeHtml(alert.areaDesc()))
            .append("<br/>").append(Kml.escapeHtml(alert.severity())).append(", ")
            .append(Kml.escapeHtml(alert.certainty())).append(", ").append(Kml.escapeHtml(alert.urgency()))
            .append("<br/>From ").append(Kml.readable(alert.effective() != null ? alert.effective() : alert.sent()))
            .append(" to ").append(Kml.readable(end(alert)));
        if (alert.instruction() != null) {
            html.append("<br/><br/>").append(Kml.escapeHtml(alert.instruction()).replace("\n", " "));
        }
        html.append("<br/><br/>").append(Kml.escapeHtml(alert.senderName()));
        if ("zones".equals(alert.geometrySource())) {
            html.append("; area drawn from its ").append(alert.zones().size()).append(" forecast zones");
        }

        Map<String, Object> p = new LinkedHashMap<>();
        p.put("name", alert.event());
        p.put("description", html.toString());
        p.put("begin", (alert.effective() != null ? alert.effective() : alert.sent()).toString());
        p.put("end", end(alert).toString());
        p.put("polygons", Areas.kmlPolygons(area));
        return p;
    }

    private static Instant end(WeatherAlert alert) {
        return alert.ends() != null ? alert.ends() : alert.expires();
    }
}
