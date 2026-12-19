package com.elihusmails.camelplayground.earthquakes;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * What the earthquake endpoints were asked for, checked: an area, a time window, a
 * smallest magnitude and a limit. Parsed from the query parameters; any that are
 * missing take their defaults.
 *
 * @param west         westmost longitude, -180 to 180
 * @param south        southmost latitude, -90 to 90
 * @param east         eastmost longitude; less than {@code west} when the area
 *                     crosses the 180th meridian (the antimeridian)
 * @param north        northmost latitude, at least {@code south}
 * @param minMagnitude smallest magnitude, or null for every event (even those
 *                     with no magnitude yet)
 * @param hours        how far back to look
 * @param limit        most events to return, newest first
 */
public record EarthquakeQuery(double west, double south, double east, double north,
                              Double minMagnitude, int hours, int limit) {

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
        double west = -180, south = -90, east = 180, north = 90;
        if (bbox != null && !bbox.isBlank()) {
            String[] parts = bbox.split(",");
            if (parts.length != 4) {
                throw new IllegalArgumentException("bbox must be west,south,east,north, not '" + bbox + "'");
            }
            west = degrees(parts[0], -180, 180, "bbox west");
            south = degrees(parts[1], -90, 90, "bbox south");
            east = degrees(parts[2], -180, 180, "bbox east");
            north = degrees(parts[3], -90, 90, "bbox north");
            if (south > north) {
                throw new IllegalArgumentException("bbox south (" + south + ") is north of north (" + north + ")");
            }
        }
        return new EarthquakeQuery(west, south, east, north,
            blank(minMagnitude) ? null : number(minMagnitude, -10, 10, "minMagnitude"),
            blank(hours) ? DEFAULT_HOURS : (int) whole(hours, 1, MAXIMUM_HOURS, "hours"),
            blank(limit) ? DEFAULT_LIMIT : (int) whole(limit, 1, MAXIMUM_LIMIT, "limit"));
    }

    /** True when the area crosses the 180th meridian, so it is two longitude ranges. */
    public boolean crossesAntimeridian() {
        return west > east;
    }

    /** The named parameters of the earthquake endpoints' SQL, for events up to {@code now}. */
    public Map<String, Object> toSqlParameters(Instant now) {
        Map<String, Object> params = new LinkedHashMap<>();
        params.put("west", west);
        params.put("south", south);
        params.put("east", east);
        params.put("north", north);
        params.put("crossesAntimeridian", crossesAntimeridian());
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

    private static boolean blank(String s) {
        return s == null || s.isBlank();
    }

    private static double degrees(String value, double min, double max, String name) {
        return number(value, min, max, name);
    }

    private static double number(String value, double min, double max, String name) {
        try {
            double number = Double.parseDouble(value.strip());
            if (number >= min && number <= max) {
                return number;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(name + " must be a number from " + fmt(min) + " to " + fmt(max)
            + ", not '" + value + "'");
    }

    private static long whole(String value, long min, long max, String name) {
        try {
            long number = Long.parseLong(value.strip());
            if (number >= min && number <= max) {
                return number;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(name + " must be a whole number from " + min + " to " + max
            + ", not '" + value + "'");
    }

    private static String fmt(double d) {
        return d == Math.rint(d) ? String.valueOf((long) d) : String.valueOf(d);
    }
}
