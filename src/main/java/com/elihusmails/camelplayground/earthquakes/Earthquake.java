package com.elihusmails.camelplayground.earthquakes;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * One earthquake (or other seismic event) from the USGS feed, one version of it:
 * USGS revises events after they first appear (a reviewed magnitude, a better
 * location), and each revision has a later {@code updated} time.
 *
 * Travels over Kafka as JSON, and is what the REST API returns. Times are ISO-8601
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
 */
public record Earthquake(String id, Double magnitude, String magnitudeType, String place,
                         Instant time, Instant updated, Double longitude, Double latitude,
                         Double depthKm, String status, String type, String url, String alert,
                         boolean tsunami) {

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
        row.put("occurredAt", toOffsetDateTime(time));
        row.put("updatedAt", toOffsetDateTime(updated));
        row.put("longitude", longitude);
        row.put("latitude", latitude);
        row.put("depthKm", depthKm);
        row.put("status", status);
        row.put("eventType", type);
        row.put("url", url);
        row.put("alert", alert);
        row.put("tsunami", tsunami);
        return row;
    }

    /** A row of the {@code earthquakes} table, as camel-sql returns it, as an Earthquake. */
    public static Earthquake fromRow(Map<String, Object> row) {
        return new Earthquake(
            (String) row.get("id"),
            toDouble(row.get("magnitude")),
            (String) row.get("magnitude_type"),
            (String) row.get("place"),
            toInstant(row.get("occurred_at")),
            toInstant(row.get("updated_at")),
            toDouble(row.get("longitude")),
            toDouble(row.get("latitude")),
            toDouble(row.get("depth_km")),
            (String) row.get("status"),
            (String) row.get("event_type"),
            (String) row.get("url"),
            (String) row.get("alert"),
            Boolean.TRUE.equals(row.get("tsunami")));
    }

    public static java.util.List<Earthquake> fromRows(java.util.List<Map<String, Object>> rows) {
        return rows.stream().map(Earthquake::fromRow).toList();
    }

    private static OffsetDateTime toOffsetDateTime(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }

    private static Double toDouble(Object value) {
        return value == null ? null : ((Number) value).doubleValue();
    }

    /** Postgres returns a TIMESTAMP WITH TIME ZONE as a Timestamp, H2 as an OffsetDateTime. */
    private static Instant toInstant(Object value) {
        return switch (value) {
            case null -> null;
            case Timestamp timestamp -> timestamp.toInstant();
            case OffsetDateTime dateTime -> dateTime.toInstant();
            case Instant instant -> instant;
            default -> throw new IllegalStateException("Unexpected timestamp value: " + value.getClass());
        };
    }
}
