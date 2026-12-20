package com.elihusmails.camelplayground.incidents;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;

/**
 * Builds what templates/incident-alerts.kml.ftlx needs: the alerts in two folders,
 * still open (large and red) and closed since (small and grey).
 */
public final class IncidentAlertsKml {

    private IncidentAlertsKml() {
    }

    public static Map<String, Object> of(List<IncidentAlert> alerts) {
        List<Map<String, String>> open = new ArrayList<>();
        List<Map<String, String>> closed = new ArrayList<>();
        alerts.forEach(a -> (a.active() ? open : closed).add(placemark(a)));

        Map<String, Object> model = new LinkedHashMap<>();
        model.put("folders", List.of(
            folder("alert-open", "Open (" + open.size() + ")", "ff0000ff", "1.3", open),
            folder("alert-closed", "Closed since (" + closed.size() + ")", "ff9e9e9e", "0.8", closed)));
        model.put("description", alerts.size() + " incident alerts in view, raised by CamelPlayground's "
            + "incident-alerts consumer group");
        return model;
    }

    private static Map<String, Object> folder(String styleId, String name, String color, String scale,
                                              List<Map<String, String>> placemarks) {
        Map<String, Object> folder = new LinkedHashMap<>();
        folder.put("styleId", styleId);
        folder.put("name", name);
        folder.put("color", color);
        folder.put("scale", scale);
        folder.put("placemarks", placemarks);
        return folder;
    }

    private static Map<String, String> placemark(IncidentAlert alert) {
        Incident incident = alert.incident();
        String description = IncidentsKml.details(incident)
            + "<br/><br/><b>Alert:</b> " + Kml.escapeHtml(alert.reason())
            + "<br/>Raised " + Kml.readable(alert.raisedAt(), IncidentPageParser.ZONE)
            + (alert.active() ? "" : "<br/>Closed " + Kml.readable(alert.endedAt(), IncidentPageParser.ZONE));
        Map<String, String> p = new LinkedHashMap<>();
        p.put("name", incident.type());
        p.put("description", description);
        p.put("coordinates", Kml.coordinate(incident.longitude(), incident.latitude()));
        return p;
    }
}
