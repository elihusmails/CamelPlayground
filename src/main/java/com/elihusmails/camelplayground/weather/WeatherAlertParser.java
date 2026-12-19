package com.elihusmails.camelplayground.weather;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;

import com.elihusmails.camelplayground.geo.Areas;
import com.elihusmails.camelplayground.geo.GeoJson;
import org.locationtech.jts.geom.Geometry;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads https://api.weather.gov/alerts/active, a GeoJSON FeatureCollection with one
 * Feature per active alert. About one alert in thirty comes with a polygon; the
 * rest name the zones they cover (affectedZones), and their geometry is null here.
 */
@Component("weatherAlertParser")
public class WeatherAlertParser {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    public List<WeatherAlert> parse(String geoJson) {
        List<WeatherAlert> alerts = new ArrayList<>();
        for (JsonNode feature : JSON.readTree(geoJson).path("features")) {
            alerts.add(alert(feature));
        }
        return alerts;
    }

    /** A zone, as https://api.weather.gov/zones/forecast/WAZ036 returns it: its name and outline. */
    public static Zone parseZone(String geoJson) {
        JsonNode zone = JSON.readTree(geoJson);
        return new Zone(zone.at("/properties/name").asString(null), GeoJson.toGeometry(zone.get("geometry")));
    }

    /** @param outline null if the NWS gave none */
    public record Zone(String name, Geometry outline) {
    }

    private static WeatherAlert alert(JsonNode feature) {
        JsonNode p = feature.path("properties");
        List<String> zones = new ArrayList<>();
        p.path("affectedZones").forEach(z -> zones.add(z.asString()));
        Geometry area = GeoJson.toGeometry(feature.get("geometry"));
        return new WeatherAlert(
            text(p, "id"), text(p, "event"), text(p, "headline"), text(p, "severity"), text(p, "certainty"),
            text(p, "urgency"), text(p, "areaDesc"), text(p, "senderName"),
            time(p, "sent"), time(p, "effective"), time(p, "onset"), time(p, "expires"), time(p, "ends"),
            text(p, "messageType"), text(p, "description"), text(p, "instruction"),
            zones,
            area == null ? null : GeoJson.toJson(area),
            area == null ? null : "alert",
            area == null ? null : Areas.bounds(area));
    }

    private static String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asString();
    }

    /** NWS times carry the office's offset, such as 2026-12-19T13:29:00-08:00. */
    private static Instant time(JsonNode node, String field) {
        String value = text(node, field);
        return value == null ? null : OffsetDateTime.parse(value).toInstant();
    }
}
