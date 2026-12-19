package com.elihusmails.camelplayground.geo;

import java.util.ArrayList;
import java.util.List;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.util.PolygonExtracter;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.JsonNodeFactory;
import tools.jackson.databind.node.ObjectNode;

/**
 * Converts GeoJSON areas (Polygon, MultiPolygon, or a GeometryCollection of them) to
 * JTS geometries and back. Only areas: the weather alerts have no other shapes.
 * Coordinates are [longitude, latitude], as in GeoJSON and KML.
 */
public final class GeoJson {

    /** Coordinates kept to 4 decimal places, about 10 metres. */
    public static final GeometryFactory FACTORY = new GeometryFactory(new PrecisionModel(10_000));

    private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

    private GeoJson() {
    }

    /**
     * @return the area, or null if the node is null or holds no polygon
     * @throws IllegalArgumentException if it is malformed
     */
    public static Geometry toGeometry(JsonNode geometry) {
        if (geometry == null || geometry.isNull() || geometry.isMissingNode()) {
            return null;
        }
        List<Polygon> polygons = new ArrayList<>();
        collect(geometry, polygons);
        if (polygons.isEmpty()) {
            return null;
        }
        return polygons.size() == 1 ? polygons.getFirst() : FACTORY.createMultiPolygon(polygons.toArray(Polygon[]::new));
    }

    /** The area as GeoJSON: a Polygon or a MultiPolygon. Anything that is not an area is left out. */
    public static JsonNode toJson(Geometry geometry) {
        List<Polygon> polygons = polygons(geometry);
        ObjectNode node = NODES.objectNode();
        if (polygons.size() == 1) {
            node.put("type", "Polygon");
            node.set("coordinates", rings(polygons.getFirst()));
        } else {
            node.put("type", "MultiPolygon");
            ArrayNode coordinates = node.putArray("coordinates");
            polygons.forEach(p -> coordinates.add(rings(p)));
        }
        return node;
    }

    /** The polygons of an area, whatever kind of geometry holds them. */
    @SuppressWarnings("unchecked")
    public static List<Polygon> polygons(Geometry geometry) {
        if (geometry instanceof Polygon p) {
            return List.of(p);
        }
        return (List<Polygon>) (List<?>) PolygonExtracter.getPolygons(geometry);
    }

    private static void collect(JsonNode geometry, List<Polygon> polygons) {
        String type = geometry.path("type").asString("");
        switch (type) {
            case "Polygon" -> polygons.add(polygon(geometry.get("coordinates")));
            case "MultiPolygon" -> geometry.get("coordinates").forEach(p -> polygons.add(polygon(p)));
            case "GeometryCollection" -> geometry.get("geometries").forEach(g -> collect(g, polygons));
            default -> {
                // Points and lines have no area: ignored
            }
        }
    }

    private static Polygon polygon(JsonNode rings) {
        if (rings == null || !rings.isArray() || rings.isEmpty()) {
            throw new IllegalArgumentException("A polygon needs at least one ring: " + rings);
        }
        LinearRing shell = ring(rings.get(0));
        LinearRing[] holes = new LinearRing[rings.size() - 1];
        for (int i = 1; i < rings.size(); i++) {
            holes[i - 1] = ring(rings.get(i));
        }
        return FACTORY.createPolygon(shell, holes);
    }

    private static LinearRing ring(JsonNode points) {
        Coordinate[] coordinates = new Coordinate[points.size()];
        for (int i = 0; i < points.size(); i++) {
            JsonNode point = points.get(i);
            coordinates[i] = new Coordinate(point.get(0).asDouble(), point.get(1).asDouble());
            FACTORY.getPrecisionModel().makePrecise(coordinates[i]);
        }
        return FACTORY.createLinearRing(coordinates);
    }

    private static ArrayNode rings(Polygon polygon) {
        ArrayNode rings = NODES.arrayNode();
        rings.add(points(polygon.getExteriorRing().getCoordinates()));
        for (int i = 0; i < polygon.getNumInteriorRing(); i++) {
            rings.add(points(polygon.getInteriorRingN(i).getCoordinates()));
        }
        return rings;
    }

    private static ArrayNode points(Coordinate[] coordinates) {
        ArrayNode points = NODES.arrayNode();
        for (Coordinate c : coordinates) {
            points.addArray().add(c.x).add(c.y);
        }
        return points;
    }
}
