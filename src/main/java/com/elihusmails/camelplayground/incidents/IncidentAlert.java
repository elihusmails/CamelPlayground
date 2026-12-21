package com.elihusmails.camelplayground.incidents;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;

/**
 * An alert raised for a serious incident by IncidentAlertRoute: the incident as it
 * was when the alert was raised, why, and when the incident closed.
 *
 * @param incident the incident, as first seen to be serious
 * @param reason   which rule raised it, such as "Priority Dispatch level E"
 * @param raisedAt when the alert route read it
 * @param endedAt  when the incident closed (its tombstone's time), or null while it is open
 */
public record IncidentAlert(Incident incident, String reason, Instant raisedAt, Instant endedAt) {

    public boolean active() {
        return endedAt == null;
    }

    /** The named parameters of IncidentAlertRoute's MERGE. */
    public Map<String, Object> toSqlParameters() {
        Map<String, Object> row = new LinkedHashMap<>(incident.toSqlParameters());
        row.put("reason", reason);
        row.put("raisedAt", SqlValues.timestamp(raisedAt));
        return row;
    }

    /** A row of the {@code incident_alerts} table, as camel-sql returns it. */
    public static IncidentAlert fromRow(Map<String, Object> row) {
        return new IncidentAlert(Incident.fromRow(row), (String) row.get("reason"),
            SqlValues.instant(row.get("raised_at")), SqlValues.instant(row.get("ended_at")));
    }

    public static List<IncidentAlert> fromRows(List<Map<String, Object>> rows) {
        return rows.stream().map(IncidentAlert::fromRow).toList();
    }
}
