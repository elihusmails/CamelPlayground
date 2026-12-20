package com.elihusmails.camelplayground.incidents;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

import com.elihusmails.camelplayground.geo.BoundingBox;
import com.elihusmails.camelplayground.geo.QueryParameters;

/**
 * What the incident endpoints were asked for: an area, a category and a limit.
 *
 * @param area     where; the whole globe by default
 * @param category only this kind, or null for all
 * @param limit    most incidents to return, newest first
 */
public record IncidentQuery(BoundingBox area, IncidentCategory category, int limit) {

    public static final int DEFAULT_LIMIT = 500;
    public static final int MAXIMUM_LIMIT = 1000;

    /** @throws IllegalArgumentException if any is malformed or out of range */
    public static IncidentQuery parse(String bbox, String category, String limit) {
        return new IncidentQuery(BoundingBox.parse(bbox), category(category),
            QueryParameters.whole(limit, 1, MAXIMUM_LIMIT, DEFAULT_LIMIT, "limit"));
    }

    static IncidentCategory category(String value) {
        if (QueryParameters.blank(value)) {
            return null;
        }
        try {
            return IncidentCategory.valueOf(value.strip().toUpperCase(Locale.ROOT));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("category must be POLICE, FIRE, MEDICAL or OTHER, not '" + value + "'",
                e);
        }
    }

    public Map<String, Object> toSqlParameters() {
        Map<String, Object> params = new LinkedHashMap<>();
        area.putSqlParameters(params);
        params.put("category", category == null ? null : category.name());
        params.put("limit", limit);
        return params;
    }

    /** The filters as a query string, for the network link to pass on. */
    public String filtersAsQueryString() {
        return "limit=" + limit + (category == null ? "" : "&category=" + category.name());
    }
}
