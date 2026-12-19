package com.elihusmails.camelplayground.geo;

import java.util.Map;

/**
 * An area of the globe, as Google Earth's network links send it ({@code
 * bbox=west,south,east,north}, in degrees). Every endpoint that takes {@code bbox}
 * parses it here.
 *
 * @param west  westmost longitude, -180 to 180
 * @param south southmost latitude, -90 to 90
 * @param east  eastmost longitude; less than {@code west} when the area crosses the
 *              180th meridian (the antimeridian), as a view of the Pacific does
 * @param north northmost latitude, at least {@code south}
 */
public record BoundingBox(double west, double south, double east, double north) {

    public static final BoundingBox WORLD = new BoundingBox(-180, -90, 180, 90);

    /**
     * @param bbox "west,south,east,north", or null or blank for the whole globe
     * @throws IllegalArgumentException if it is malformed or out of range
     */
    public static BoundingBox parse(String bbox) {
        if (QueryParameters.blank(bbox)) {
            return WORLD;
        }
        String[] parts = bbox.split(",");
        if (parts.length != 4) {
            throw new IllegalArgumentException("bbox must be west,south,east,north, not '" + bbox + "'");
        }
        double west = QueryParameters.number(parts[0], -180, 180, "bbox west");
        double south = QueryParameters.number(parts[1], -90, 90, "bbox south");
        double east = QueryParameters.number(parts[2], -180, 180, "bbox east");
        double north = QueryParameters.number(parts[3], -90, 90, "bbox north");
        if (south > north) {
            throw new IllegalArgumentException("bbox south (" + south + ") is north of north (" + north + ")");
        }
        return new BoundingBox(west, south, east, north);
    }

    /** True when the area crosses the 180th meridian, so it is two longitude ranges. */
    public boolean crossesAntimeridian() {
        return west > east;
    }

    /**
     * Adds west, south, east, north and crossesAntimeridian to an SQL statement's
     * named parameters. A point is inside when
     * {@code latitude BETWEEN :#south AND :#north} and either
     * {@code NOT :#crossesAntimeridian AND longitude BETWEEN :#west AND :#east} or
     * {@code :#crossesAntimeridian AND (longitude >= :#west OR longitude <= :#east)}.
     */
    public void putSqlParameters(Map<String, Object> params) {
        params.put("west", west);
        params.put("south", south);
        params.put("east", east);
        params.put("north", north);
        params.put("crossesAntimeridian", crossesAntimeridian());
    }
}
