package com.elihusmails.camelplayground.earthquakes;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;

/**
 * One earthquake (or other seismic event) from the USGS feed, one version of it:
 * USGS revises events after they first appear (a reviewed magnitude, a better
 * location), and each revision has a later {@code updated} time.
 *
 * Travels over Kafka as Avro (see EarthquakeAvro), and is what the REST API returns as JSON. Times are ISO-8601
 * instants in JSON. {@code magnitude} can be null, as the feed allows.
 *
 * @param id            USGS event id, such as "us7000u78j": stable across revisions
 * @param magnitude     magnitude, or null if not yet known
 * @param magnitudeType how it was measured, such as "ml" or "mww"
 * @param place         a description of where, such as "6 km SSE of Loma Linda, CA"
 * @param time          when it happened
 * @param updated       when USGS last revised it
 * @param longitude     degrees east, -180 to 180
 * @param latitude      degrees north, -90 to 90
 * @param depthKm       depth below the surface in km
 * @param status        "automatic" or "reviewed" (by a seismologist)
 * @param type          "earthquake", "quarry blast", "explosion" and so on
 * @param url           the event's page on the USGS site
 * @param alert         PAGER impact alert level ("green" to "red"), or null
 * @param tsunami       whether a tsunami message was issued
 * @param felt          how many people reported feeling it to USGS's "Did You Feel It?",
 *                      or null if nobody has (added in version 2 of the Avro schema)
 */
public record Earthquake(String id, Double magnitude, String magnitudeType, String place,
                         Instant time, Instant updated, Double longitude, Double latitude,
                         Double depthKm, String status, String type, String url, String alert,
                         boolean tsunami, Integer felt) {

    /** Identifies this revision of the event, for the feed route's idempotent consumer. */
    public String revisionKey() {
        return id + "@" + (updated == null ? "" : updated.toEpochMilli());
    }

    /** The named parameters of PersistEarthquakeRoute's SQL. */
    public Map<String, Object> toSqlParameters() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("magnitude", magnitude);
        row.put("magnitudeType", magnitudeType);
        row.put("place", place);
        row.put("occurredAt", SqlValues.timestamp(time));
        row.put("updatedAt", SqlValues.timestamp(updated));
        row.put("longitude", longitude);
        row.put("latitude", latitude);
        row.put("depthKm", depthKm);
        row.put("status", status);
        row.put("eventType", type);
        row.put("url", url);
        row.put("alert", alert);
        row.put("tsunami", tsunami);
        row.put("felt", felt);
        return row;
    }

    /** A row of the {@code earthquakes} table, as camel-sql returns it, as an Earthquake. */
    public static Earthquake fromRow(Map<String, Object> row) {
        return new Earthquake(
            (String) row.get("id"),
            SqlValues.number(row.get("magnitude")),
            (String) row.get("magnitude_type"),
            (String) row.get("place"),
            SqlValues.instant(row.get("occurred_at")),
            SqlValues.instant(row.get("updated_at")),
            SqlValues.number(row.get("longitude")),
            SqlValues.number(row.get("latitude")),
            SqlValues.number(row.get("depth_km")),
            (String) row.get("status"),
            (String) row.get("event_type"),
            (String) row.get("url"),
            (String) row.get("alert"),
            Boolean.TRUE.equals(row.get("tsunami")),
            row.get("felt") instanceof Number n ? n.intValue() : null);
    }

    public static List<Earthquake> fromRows(List<Map<String, Object>> rows) {
        return rows.stream().map(Earthquake::fromRow).toList();
    }
}
