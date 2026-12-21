package com.elihusmails.camelplayground.incidents;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

import com.elihusmails.camelplayground.geo.BoundingBox;
import com.elihusmails.camelplayground.geo.QueryParameters;

/**
 * What the incident alert endpoints were asked for: an area, how far back, and a limit.
 *
 * @param area  where; the whole globe by default
 * @param hours alerts raised in this many past hours, open or closed since
 * @param limit most alerts to return, newest first
 */
public record IncidentAlertQuery(BoundingBox area, int hours, int limit) {

    public static final int DEFAULT_HOURS = 24;
    public static final int MAXIMUM_HOURS = 168;
    public static final int DEFAULT_LIMIT = 500;
    public static final int MAXIMUM_LIMIT = 1000;

    /** @throws IllegalArgumentException if any is malformed or out of range */
    public static IncidentAlertQuery parse(String bbox, String hours, String limit) {
        return new IncidentAlertQuery(BoundingBox.parse(bbox),
            QueryParameters.whole(hours, 1, MAXIMUM_HOURS, DEFAULT_HOURS, "hours"),
            QueryParameters.whole(limit, 1, MAXIMUM_LIMIT, DEFAULT_LIMIT, "limit"));
    }

    public Map<String, Object> toSqlParameters(Instant now) {
        Map<String, Object> params = new LinkedHashMap<>();
        area.putSqlParameters(params);
        params.put("since", now.minus(Duration.ofHours(hours)).atOffset(ZoneOffset.UTC));
        params.put("limit", limit);
        return params;
    }

    /** The filters as a query string, for the network link to pass on. */
    public String filtersAsQueryString() {
        return "hours=" + hours + "&limit=" + limit;
    }
}
