package com.elihusmails.camelplayground.weather;

import java.time.Instant;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;
import com.elihusmails.camelplayground.geo.BoundingBox;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * One active watch, warning or advisory from the National Weather Service (api.weather.gov).
 *
 * NWS alerts do not change: an update is a new alert, with a new id, and the one it
 * replaces drops off the list of active alerts. So the id is the whole identity, and
 * the Kafka key.
 *
 * Most alerts are for forecast zones and come with no polygon of their own; the feed
 * route fills in {@code geometry} from the zones' outlines before publishing, so the
 * message carries everything a consumer needs (event-carried state transfer).
 *
 * @param id             the NWS id, such as "urn:oid:2.49.0.1.840.0.600145...001.1"
 * @param event          what, such as "Winter Storm Warning"
 * @param headline       one line for people, may be null
 * @param severity       Extreme, Severe, Moderate, Minor or Unknown
 * @param certainty      Observed, Likely, Possible, Unlikely or Unknown
 * @param urgency        Immediate, Expected, Future, Past or Unknown
 * @param areaDesc       the places it covers, in words
 * @param senderName     the NWS office, such as "NWS Spokane WA"
 * @param sent           when it was issued
 * @param effective      when it takes effect
 * @param onset          when the weather is expected to begin, may be null
 * @param expires        when this message stops being current
 * @param ends           when the weather is expected to end, may be null
 * @param messageType    Alert, Update or Cancel
 * @param description    the full text, may be null
 * @param instruction    what to do, may be null
 * @param zones          the API URLs of the zones it covers
 * @param geometry       its area as GeoJSON (Polygon or MultiPolygon), or null if not known
 * @param geometrySource "alert" if the NWS sent the polygon, "zones" if made from its zones
 * @param bounds         box around geometry, or null with it
 */
public record WeatherAlert(String id, String event, String headline, String severity, String certainty,
                           String urgency, String areaDesc, String senderName, Instant sent, Instant effective,
                           Instant onset, Instant expires, Instant ends, String messageType, String description,
                           String instruction, List<String> zones, JsonNode geometry, String geometrySource,
                           BoundingBox bounds) {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    public WeatherAlert {
        zones = zones == null ? List.of() : List.copyOf(zones);
        // Read back from JSON, "geometry": null is a NullNode, not null
        if (geometry != null && (geometry.isNull() || geometry.isMissingNode())) {
            geometry = null;
        }
    }

    /** True if this alert still needs an area made from its zones. */
    public boolean needsZoneGeometry() {
        return geometry == null && !zones.isEmpty();
    }

    /** This alert with the given area. */
    public WeatherAlert withGeometry(JsonNode area, String source, BoundingBox areaBounds) {
        return new WeatherAlert(id, event, headline, severity, certainty, urgency, areaDesc, senderName, sent,
            effective, onset, expires, ends, messageType, description, instruction, zones, area, source,
            areaBounds);
    }

    /** The named parameters of PersistWeatherAlertRoute's MERGE. */
    public Map<String, Object> toSqlParameters() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("eventName", event);
        row.put("headline", headline);
        row.put("severity", severity);
        row.put("certainty", certainty);
        row.put("urgency", urgency);
        row.put("areaDesc", areaDesc);
        row.put("senderName", senderName);
        row.put("sent", SqlValues.timestamp(sent));
        row.put("effective", SqlValues.timestamp(effective));
        row.put("onset", SqlValues.timestamp(onset));
        row.put("expires", SqlValues.timestamp(expires));
        row.put("ends", SqlValues.timestamp(ends));
        row.put("messageType", messageType);
        row.put("description", description);
        row.put("instruction", instruction);
        row.put("zones", String.join(" ", zones));
        row.put("geometry", geometry == null ? null : geometry.toString());
        row.put("geometrySource", geometrySource);
        row.put("west", bounds == null ? null : bounds.west());
        row.put("south", bounds == null ? null : bounds.south());
        row.put("east", bounds == null ? null : bounds.east());
        row.put("north", bounds == null ? null : bounds.north());
        return row;
    }

    /** A row of the {@code weather_alerts} table, as camel-sql returns it. */
    public static WeatherAlert fromRow(Map<String, Object> row) {
        String zones = (String) row.get("zones");
        String geometry = (String) row.get("geometry");
        Double west = SqlValues.number(row.get("west"));
        return new WeatherAlert(
            (String) row.get("id"),
            (String) row.get("event_name"),
            (String) row.get("headline"),
            (String) row.get("severity"),
            (String) row.get("certainty"),
            (String) row.get("urgency"),
            (String) row.get("area_desc"),
            (String) row.get("sender_name"),
            SqlValues.instant(row.get("sent")),
            SqlValues.instant(row.get("effective")),
            SqlValues.instant(row.get("onset")),
            SqlValues.instant(row.get("expires")),
            SqlValues.instant(row.get("ends")),
            (String) row.get("message_type"),
            (String) row.get("description"),
            (String) row.get("instruction"),
            zones == null || zones.isBlank() ? List.of() : Arrays.asList(zones.split(" ")),
            geometry == null ? null : JSON.readTree(geometry),
            (String) row.get("geometry_source"),
            west == null ? null : new BoundingBox(west, SqlValues.number(row.get("south")),
                SqlValues.number(row.get("east")), SqlValues.number(row.get("north"))));
    }

    public static List<WeatherAlert> fromRows(List<Map<String, Object>> rows) {
        return rows.stream().map(WeatherAlert::fromRow).toList();
    }
}
