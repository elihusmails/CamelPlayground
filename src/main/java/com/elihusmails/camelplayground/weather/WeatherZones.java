package com.elihusmails.camelplayground.weather;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import com.elihusmails.camelplayground.db.SqlValues;
import com.elihusmails.camelplayground.geo.Areas;
import com.elihusmails.camelplayground.geo.GeoJson;
import org.locationtech.jts.geom.Geometry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

/**
 * The outlines of NWS zones, fetched once each and kept: in memory, and in the
 * {@code weather_zones} table so a restart need not fetch them again. Zones change
 * rarely (the NWS revises a few a year), so a zone is never fetched twice; delete
 * its row to have it fetched again.
 *
 * Outlines are simplified before they are kept (see Areas.simplify): a coastal
 * zone can be 4 MB of GeoJSON, too big for a Kafka message (1 MB by default) and
 * far more detail than a map of a weather alert needs.
 */
@Component("weatherZones")
public class WeatherZones {

    private static final Logger LOG = LoggerFactory.getLogger(WeatherZones.class);
    private static final JsonMapper JSON = JsonMapper.builder().build();

    static final String MERGE_SQL = "MERGE INTO weather_zones AS t USING (SELECT"
        + " CAST(? AS VARCHAR(255)) AS id, CAST(? AS VARCHAR(255)) AS name, CAST(? AS VARCHAR) AS geometry,"
        + " CAST(? AS TIMESTAMP WITH TIME ZONE) AS fetched_at) AS s ON t.id = s.id"
        + " WHEN MATCHED THEN UPDATE SET name = s.name, geometry = s.geometry, fetched_at = s.fetched_at"
        + " WHEN NOT MATCHED THEN INSERT (id, name, geometry, fetched_at)"
        + " VALUES (s.id, s.name, s.geometry, s.fetched_at)";

    private final JdbcTemplate jdbc;
    private final double toleranceDegrees;
    /** Zone URL to outline; empty for a zone the NWS gave no outline for. */
    private final Map<String, Optional<Geometry>> outlines = new ConcurrentHashMap<>();

    public WeatherZones(JdbcTemplate jdbc, @Value("${weather-alerts.zone-tolerance:0.005}") double toleranceDegrees) {
        this.jdbc = jdbc;
        this.toleranceDegrees = toleranceDegrees;
    }

    /** The zones, of those given, whose outline is not yet kept: these need fetching. */
    public List<String> missing(List<String> zoneUrls) {
        List<String> missing = new ArrayList<>();
        for (String url : zoneUrls) {
            if (!outlines.containsKey(url) && !load(url)) {
                missing.add(url);
            }
        }
        return missing;
    }

    /** Keeps a zone just fetched: {@code geoJson} is the NWS's answer for {@code url}. */
    public void store(String url, String geoJson) {
        WeatherAlertParser.Zone zone = WeatherAlertParser.parseZone(geoJson);
        Geometry outline = zone.outline() == null ? null : Areas.simplify(zone.outline(), toleranceDegrees);
        jdbc.update(MERGE_SQL, url, zone.name(), outline == null ? null : GeoJson.toJson(outline).toString(),
            SqlValues.timestamp(Instant.now()));
        outlines.put(url, Optional.ofNullable(outline));
        LOG.debug("Zone {} ({}): {} points, simplified to {}", url, zone.name(),
            zone.outline() == null ? 0 : zone.outline().getNumPoints(), outline == null ? 0 : outline.getNumPoints());
    }

    /**
     * The alert with its area made from its zones' outlines, merged, if it has none
     * of its own. Zones not kept (their fetch failed) are left out; an alert none of
     * whose zones are kept is returned as it is.
     */
    public WeatherAlert withZoneGeometry(WeatherAlert alert) {
        if (!alert.needsZoneGeometry()) {
            return alert;
        }
        List<Geometry> parts = alert.zones().stream()
            .map(url -> outlines.getOrDefault(url, Optional.empty()))
            .flatMap(Optional::stream)
            .toList();
        if (parts.isEmpty()) {
            return alert;
        }
        Geometry area = Areas.union(parts);
        return alert.withGeometry(GeoJson.toJson(area), "zones", Areas.bounds(area));
    }

    /** Forgets the zones kept in memory, as a restart would; for tests. */
    public void forget() {
        outlines.clear();
    }

    private boolean load(String url) {
        List<String> rows = jdbc.query("SELECT geometry FROM weather_zones WHERE id = ?",
            (rs, n) -> rs.getString(1), url);
        if (rows.isEmpty()) {
            return false;
        }
        String geometry = rows.getFirst();
        outlines.put(url, Optional.ofNullable(geometry == null ? null : GeoJson.toGeometry(JSON.readTree(geometry))));
        return true;
    }
}
