package com.elihusmails.camelplayground.incidents;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.elihusmails.camelplayground.geo.Kml;

/**
 * Builds what templates/incidents.kml.ftlx needs: the open incidents in one folder
 * per category (police, fire, medical, other), each a dot of the category's color
 * labelled with its type.
 */
public final class IncidentsKml {

    private IncidentsKml() {
    }

    public static Map<String, Object> of(List<Incident> incidents) {
        Map<IncidentCategory, List<Map<String, String>>> placemarks = new EnumMap<>(IncidentCategory.class);
        for (IncidentCategory category : IncidentCategory.values()) {
            placemarks.put(category, new ArrayList<>());
        }
        incidents.forEach(i -> placemarks.get(i.category()).add(placemark(i)));

        List<Map<String, Object>> folders = new ArrayList<>();
        for (IncidentCategory category : IncidentCategory.values()) {
            Map<String, Object> folder = new LinkedHashMap<>();
            folder.put("styleId", "incident-" + category.name().toLowerCase(Locale.ROOT));
            folder.put("name", category.label + " (" + placemarks.get(category).size() + ")");
            folder.put("color", category.kmlColor);
            folder.put("placemarks", placemarks.get(category));
            folders.add(folder);
        }
        Map<String, Object> model = new LinkedHashMap<>();
        model.put("folders", folders);
        model.put("description", incidents.size() + " open incidents in view, from the Oneida County 911 Center's "
            + "live activity feed via CamelPlayground");
        return model;
    }

    /** The balloon's details, shared with the alerts' KML. */
    static String details(Incident incident) {
        return "<b>" + Kml.escapeHtml(incident.type()) + "</b><br/>"
            + Kml.escapeHtml(incident.location()) + "<br/>"
            + Kml.escapeHtml(incident.agencies()) + "<br/>"
            + "Created " + Kml.readable(incident.createdAt(), IncidentPageParser.ZONE)
            + ", " + Kml.escapeHtml(incident.status().toLowerCase(Locale.ROOT)) + "<br/>"
            + "Sequence no. " + Kml.escapeHtml(incident.sequenceNo());
    }

    private static Map<String, String> placemark(Incident incident) {
        Map<String, String> p = new LinkedHashMap<>();
        p.put("name", incident.type());
        p.put("description", details(incident));
        p.put("when", incident.createdAt().toString());
        p.put("coordinates", Kml.coordinate(incident.longitude(), incident.latitude()));
        return p;
    }
}
