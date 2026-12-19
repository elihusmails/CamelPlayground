package com.elihusmails.camelplayground.earthquakes;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

import com.elihusmails.camelplayground.geo.BoundingBox;
import com.elihusmails.camelplayground.geo.QueryParameters;

/**
 * What the earthquake endpoints were asked for, checked: an area, a time window, a
 * smallest magnitude and a limit. Parsed from the query parameters; any that are
 * missing take their defaults.
 *
 * @param area         where; the whole globe by default
 * @param minMagnitude smallest magnitude, or null for every event (even those
 *                     with no magnitude yet)
 * @param hours        how far back to look
 * @param limit        most events to return, newest first
 */
public record EarthquakeQuery(BoundingBox area, Double minMagnitude, int hours, int limit) {

    public static final int DEFAULT_HOURS = 24;
    public static final int MAXIMUM_HOURS = 24 * 30;
    public static final int DEFAULT_LIMIT = 500;
    public static final int MAXIMUM_LIMIT = 5000;

    /**
     * @param bbox         "west,south,east,north" in degrees, as Google Earth's network
     *                     link sends it; null for the whole globe
     * @param minMagnitude a number, or null
     * @param hours        1 to 720, or null for 24
     * @param limit        1 to 5000, or null for 500
     * @throws IllegalArgumentException if any is malformed or out of range
     */
    public static EarthquakeQuery parse(String bbox, String minMagnitude, String hours, String limit) {
        return new EarthquakeQuery(BoundingBox.parse(bbox),
            QueryParameters.blank(minMagnitude) ? null : QueryParameters.number(minMagnitude, -10, 10, "minMagnitude"),
            QueryParameters.whole(hours, 1, MAXIMUM_HOURS, DEFAULT_HOURS, "hours"),
            QueryParameters.whole(limit, 1, MAXIMUM_LIMIT, DEFAULT_LIMIT, "limit"));
    }

    /** True when the area crosses the 180th meridian, so it is two longitude ranges. */
    public boolean crossesAntimeridian() {
        return area.crossesAntimeridian();
    }

    /** The named parameters of the earthquake endpoints' SQL, for events up to {@code now}. */
    public Map<String, Object> toSqlParameters(Instant now) {
        Map<String, Object> params = new LinkedHashMap<>();
        area.putSqlParameters(params);
        params.put("minMagnitude", minMagnitude);
        params.put("since", now.minus(Duration.ofHours(hours)).atOffset(ZoneOffset.UTC));
        params.put("limit", limit);
        return params;
    }

    /** The parameters as a query string, as network-link.kml passes them on to the KML endpoint. */
    public String filtersAsQueryString() {
        StringBuilder query = new StringBuilder("hours=").append(hours).append("&limit=").append(limit);
        if (minMagnitude != null) {
            query.append("&minMagnitude=").append(minMagnitude);
        }
        return query.toString();
    }
}
