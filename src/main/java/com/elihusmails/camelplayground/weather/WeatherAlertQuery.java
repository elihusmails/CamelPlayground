package com.elihusmails.camelplayground.weather;

import java.util.LinkedHashMap;
import java.util.Map;

import com.elihusmails.camelplayground.geo.BoundingBox;
import com.elihusmails.camelplayground.geo.QueryParameters;

/**
 * What the weather alert endpoints were asked for: an area, a least severity and a limit.
 *
 * @param area        alerts whose box overlaps it; the whole globe (the default) also
 *                    takes in alerts with no area
 * @param minSeverity the least severe to include
 * @param limit       most alerts to return, most severe first
 */
public record WeatherAlertQuery(BoundingBox area, Severity minSeverity, int limit) {

    public static final int DEFAULT_LIMIT = 1000;
    public static final int MAXIMUM_LIMIT = 5000;

    /** @throws IllegalArgumentException if any is malformed or out of range */
    public static WeatherAlertQuery parse(String bbox, String minSeverity, String limit) {
        return new WeatherAlertQuery(BoundingBox.parse(bbox),
            QueryParameters.blank(minSeverity) ? Severity.UNKNOWN : Severity.parse(minSeverity),
            QueryParameters.whole(limit, 1, MAXIMUM_LIMIT, DEFAULT_LIMIT, "limit"));
    }

    public Map<String, Object> toSqlParameters() {
        Map<String, Object> params = new LinkedHashMap<>();
        area.putSqlParameters(params);
        params.put("world", area.equals(BoundingBox.WORLD));
        params.put("minRank", minSeverity.rank);
        params.put("limit", limit);
        return params;
    }

    /** The filters as a query string, for the network link to pass on. */
    public String filtersAsQueryString() {
        return "minSeverity=" + minSeverity.label + "&limit=" + limit;
    }
}
