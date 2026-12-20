package com.elihusmails.camelplayground.incidents;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

import com.elihusmails.camelplayground.geo.QueryParameters;

/**
 * What the incident count endpoints were asked for: how many past hours, and
 * optionally one town.
 *
 * @param hours the hours to show, counting the current one
 * @param town  only this town (case ignored), or null for all
 */
public record IncidentCountQuery(int hours, String town) {

    public static final int DEFAULT_HOURS = 24;
    /** The store keeps 48 hours of windows (incident-counts.retention). */
    public static final int MAXIMUM_HOURS = 48;

    /** @throws IllegalArgumentException if hours is malformed or out of range */
    public static IncidentCountQuery parse(String hours, String town) {
        return new IncidentCountQuery(QueryParameters.whole(hours, 1, MAXIMUM_HOURS, DEFAULT_HOURS, "hours"),
            QueryParameters.blank(town) ? null : town.strip());
    }

    /** The start of the earliest hour asked for. */
    public Instant from(Instant now) {
        return now.truncatedTo(ChronoUnit.HOURS).minus(Duration.ofHours(hours - 1L));
    }

    public boolean includes(String aTown) {
        return town == null || town.equalsIgnoreCase(aTown);
    }

    /** The filters as a query string, for the network link to pass on. */
    public String filtersAsQueryString() {
        return "hours=" + hours;
    }
}
