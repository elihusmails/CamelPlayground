package com.elihusmails.camelplayground.iss;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

import com.elihusmails.camelplayground.geo.Kml;

/**
 * Builds what templates/iss.kml.ftlx needs: the ISS where it is now, drawn at its
 * real height with a line down to the ground, and its track over the last orbit
 * twice: in space, and on the ground below.
 */
public final class IssKml {

    private IssKml() {
    }

    public static Map<String, Object> of(List<IssPosition> track) {
        Map<String, Object> model = new LinkedHashMap<>();
        if (track.isEmpty()) {
            model.put("description", "No positions yet");
            return model;
        }
        IssPosition now = track.getLast();
        model.put("description", "Position at " + Kml.readable(now.timestamp()) + ", from wheretheiss.at via CamelPlayground");
        model.put("current", Map.of(
            "description", String.format(Locale.ROOT,
                "<b>International Space Station</b><br/>%s<br/>%.0f km up, %,.0f km/h, %s<br/>%.2f, %.2f",
                Kml.readable(now.timestamp()), now.altitudeKm(), now.velocityKmh(),
                Kml.escapeHtml(now.visibility() == null ? "visibility not known" : now.visibility()),
                now.latitude(), now.longitude()),
            "coordinates", inSpace(now)));
        if (track.size() > 1) {
            model.put("trackName", "Track since " + Kml.readable(track.getFirst().timestamp()));
            model.put("track", track.stream().map(IssKml::inSpace).collect(Collectors.joining(" ")));
            model.put("groundTrack", track.stream().map(p -> Kml.coordinate(p.longitude(), p.latitude()))
                .collect(Collectors.joining(" ")));
        }
        return model;
    }

    private static String inSpace(IssPosition p) {
        return Kml.coordinate(p.longitude(), p.latitude(), p.altitudeKm() * 1000);
    }
}
