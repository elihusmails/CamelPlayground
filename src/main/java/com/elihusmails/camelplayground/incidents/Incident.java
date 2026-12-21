package com.elihusmails.camelplayground.incidents;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;

/**
 * One open incident on the Oneida County 911 Center's live activity feed.
 *
 * The page lists only incidents in progress; one that drops off the list has been
 * closed. Its sequence number is counted per agency, so two agencies can use the
 * same one: {@link #id()} adds the time it was created, which never changes. The
 * agencies can (more units are sent), and so can the type and location; the feed
 * route publishes the incident again when they do.
 *
 * @param id         sequence number and creation time, such as "2026-00040564@2026-12-20T21:26:00Z"
 * @param sequenceNo the 911 Center's number for it, such as "2026-00040564"
 * @param createdAt  when it was created, to the minute (the page gives Eastern time)
 * @param status     "In Progress": the only status the page shows
 * @param type       what it is, such as "DOMESTIC", or an MPDS code and name for a
 *                   medical call, such as "06D02-BREATHING PROBLEMS"
 * @param agencies   who was sent, such as "Yorkville Fire Department, Kunkel Ambulance"
 * @param location   a street and a town, such as "SEYMOUR AVE, UTICA" (no house number)
 * @param town       the town part of the location, such as "UTICA"
 * @param category   police, fire, medical or other, worked out from the type and agencies
 * @param latitude   the point the 911 Center gives for the location
 * @param longitude  likewise
 */
public record Incident(String id, String sequenceNo, Instant createdAt, String status, String type,
                       String agencies, String location, String town, IncidentCategory category,
                       double latitude, double longitude) {

    /** The id for a sequence number and creation time. */
    public static String idOf(String sequenceNo, Instant createdAt) {
        return sequenceNo + "@" + createdAt;
    }

    /** The named parameters of PersistIncidentRoute's MERGE. */
    public Map<String, Object> toSqlParameters() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("sequenceNo", sequenceNo);
        row.put("createdAt", SqlValues.timestamp(createdAt));
        row.put("status", status);
        row.put("type", type);
        row.put("agencies", agencies);
        row.put("location", location);
        row.put("town", town);
        row.put("category", category.name());
        row.put("latitude", latitude);
        row.put("longitude", longitude);
        return row;
    }

    /** A row of the {@code incidents} table, as camel-sql returns it. */
    public static Incident fromRow(Map<String, Object> row) {
        return new Incident(
            (String) row.get("id"),
            (String) row.get("sequence_no"),
            SqlValues.instant(row.get("created_at")),
            (String) row.get("status"),
            (String) row.get("incident_type"),
            (String) row.get("agencies"),
            (String) row.get("location"),
            (String) row.get("town"),
            IncidentCategory.valueOf((String) row.get("category")),
            SqlValues.number(row.get("latitude")),
            SqlValues.number(row.get("longitude")));
    }

    public static List<Incident> fromRows(List<Map<String, Object>> rows) {
        return rows.stream().map(Incident::fromRow).toList();
    }
}
