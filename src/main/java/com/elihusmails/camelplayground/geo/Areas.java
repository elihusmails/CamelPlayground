package com.elihusmails.camelplayground.geo;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Envelope;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.LineString;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.util.GeometryFixer;
import org.locationtech.jts.operation.overlayng.OverlayNGRobust;
import org.locationtech.jts.precision.GeometryPrecisionReducer;
import org.locationtech.jts.simplify.TopologyPreservingSimplifier;

/** Operations on areas: simplifying, merging, bounding, and laying them out for KML. */
public final class Areas {

    private Areas() {
    }

    /**
     * The area with fewer points: none removed that would move its edge by more than
     * {@code toleranceDegrees}, and none that would make it cross itself. An NWS
     * coastal zone can have 60,000 points; simplified to 0.005 degrees (about 500 m)
     * it keeps a few hundred and looks the same at the scale an alert is viewed.
     * An outline that crosses itself (some NWS zones do, once rounded to four
     * decimals) is repaired first, since an invalid area can be neither simplified
     * safely nor rounded.
     */
    public static Geometry simplify(Geometry area, double toleranceDegrees) {
        Geometry valid = area.isValid() ? area : GeometryFixer.fix(area);
        return GeometryPrecisionReducer.reduce(TopologyPreservingSimplifier.simplify(valid, toleranceDegrees),
            GeoJson.FACTORY.getPrecisionModel());
    }

    /**
     * The areas merged into one, so that zones side by side become a single outline.
     * If the merge fails (very rarely, on odd shapes), the areas are kept as they are,
     * side by side, in one MultiPolygon.
     */
    public static Geometry union(Collection<Geometry> areas) {
        try {
            return GeometryPrecisionReducer.reduce(OverlayNGRobust.union(areas), GeoJson.FACTORY.getPrecisionModel());
        } catch (RuntimeException e) {
            List<Polygon> polygons = new ArrayList<>();
            areas.forEach(a -> polygons.addAll(GeoJson.polygons(a)));
            return GeoJson.FACTORY.createMultiPolygon(polygons.toArray(Polygon[]::new));
        }
    }

    /** The smallest west, south, east, north box around the area. */
    public static BoundingBox bounds(Geometry area) {
        Envelope e = area.getEnvelopeInternal();
        return new BoundingBox(e.getMinX(), e.getMinY(), e.getMaxX(), e.getMaxY());
    }

    /**
     * The area's polygons for a KML template: each with its {@code outer} ring and
     * any {@code inner} rings (holes), as KML coordinate strings.
     */
    public static List<Map<String, Object>> kmlPolygons(Geometry area) {
        return GeoJson.polygons(area).stream().map(p -> {
            List<String> inner = new ArrayList<>();
            for (int i = 0; i < p.getNumInteriorRing(); i++) {
                inner.add(kmlRing(p.getInteriorRingN(i)));
            }
            return Map.<String, Object>of("outer", kmlRing(p.getExteriorRing()), "inner", inner);
        }).toList();
    }

    private static String kmlRing(LineString ring) {
        StringBuilder points = new StringBuilder();
        for (Coordinate c : ring.getCoordinates()) {
            if (!points.isEmpty()) {
                points.append(' ');
            }
            points.append(String.format(Locale.ROOT, "%.4f,%.4f", c.x, c.y));
        }
        return points.toString();
    }

    /** For log lines: "3 polygons, 412 points". */
    public static String describe(Geometry area) {
        int polygons = GeoJson.polygons(area).size();
        return polygons + (polygons == 1 ? " polygon, " : " polygons, ") + area.getNumPoints() + " points";
    }
}
