package com.elihusmails.camelplayground.fires;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

import com.elihusmails.camelplayground.geo.BoundingBox;
import com.elihusmails.camelplayground.geo.QueryParameters;

/**
 * What the fire endpoints were asked for: an area, a time window, a least fire
 * radiative power and a limit.
 *
 * @param area   where; the whole globe by default
 * @param minFrp the least fire radiative power in MW, or null for all
 * @param hours  how far back to look
 * @param limit  most detections to return, most intense first
 */
public record FireQuery(BoundingBox area, Double minFrp, int hours, int limit) {

    public static final int DEFAULT_HOURS = 24;
    public static final int MAXIMUM_HOURS = 72;
    public static final int DEFAULT_LIMIT = 5000;
    public static final int MAXIMUM_LIMIT = 20000;

    /** @throws IllegalArgumentException if any is malformed or out of range */
    public static FireQuery parse(String bbox, String minFrp, String hours, String limit) {
        return new FireQuery(BoundingBox.parse(bbox),
            QueryParameters.blank(minFrp) ? null : QueryParameters.number(minFrp, 0, 100_000, "minFrp"),
            QueryParameters.whole(hours, 1, MAXIMUM_HOURS, DEFAULT_HOURS, "hours"),
            QueryParameters.whole(limit, 1, MAXIMUM_LIMIT, DEFAULT_LIMIT, "limit"));
    }

    public Map<String, Object> toSqlParameters(Instant now) {
        Map<String, Object> params = new LinkedHashMap<>();
        area.putSqlParameters(params);
        params.put("minFrp", minFrp);
        params.put("since", now.minus(Duration.ofHours(hours)).atOffset(ZoneOffset.UTC));
        params.put("limit", limit);
        return params;
    }

    /** The filters as a query string, for the network link to pass on. */
    public String filtersAsQueryString() {
        StringBuilder query = new StringBuilder("hours=").append(hours).append("&limit=").append(limit);
        if (minFrp != null) {
            query.append("&minFrp=").append(minFrp);
        }
        return query.toString();
    }
}
