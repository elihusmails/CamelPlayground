package com.elihusmails.camelplayground.geo;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static org.assertj.core.api.Assertions.withinPercentage;

import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.quotes.Fixtures;
import com.elihusmails.camelplayground.weather.WeatherAlertParser;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Geometry;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

class AreasTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private final Geometry columbiaBasin = WeatherAlertParser.parseZone(Fixtures.weatherZone("WAZ035")).outline();
    private final Geometry spokane = WeatherAlertParser.parseZone(Fixtures.weatherZone("WAZ036")).outline();

    @Test
    void simplifyingKeepsTheShapeWithFarFewerPoints() {
        Geometry simplified = Areas.simplify(spokane, 0.005);

        assertThat(simplified.getNumPoints()).isLessThan(spokane.getNumPoints() / 2);
        assertThat(simplified.isValid()).isTrue();
        // Within 2% of the area it had
        assertThat(simplified.getArea()).isCloseTo(spokane.getArea(), withinPercentage(2));
    }

    @Test
    void anOutlineThatCrossesItselfIsRepairedBeforeItIsSimplified() {
        // The NWS outline of zone CAZ105 crosses itself once its points are rounded
        // to four decimals, and JTS will not reduce the precision of an invalid area.
        Geometry outline = WeatherAlertParser.parseZone(Fixtures.weatherZone("CAZ105")).outline();

        Geometry simplified = Areas.simplify(outline, 0.005);

        assertThat(simplified.isValid()).isTrue();
        assertThat(simplified.isEmpty()).isFalse();
        assertThat(simplified.getArea()).isCloseTo(outline.getArea(), withinPercentage(5));
    }

    @Test
    void zonesSideBySideMergeIntoOneOutline() {
        Geometry merged = Areas.union(List.of(Areas.simplify(columbiaBasin, 0.005), Areas.simplify(spokane, 0.005)));

        assertThat(GeoJson.polygons(merged)).hasSize(1);
        // The box around both zones, give or take the simplification's 0.005 degrees
        BoundingBox bounds = Areas.bounds(merged);
        assertThat(bounds.west()).isCloseTo(-119.5337, within(0.005));
        assertThat(bounds.south()).isCloseTo(46.7354, within(0.005));
        assertThat(bounds.east()).isCloseTo(-117.0397, within(0.005));
        assertThat(bounds.north()).isCloseTo(48.0778, within(0.005));
    }

    @Test
    void geoJsonRoundTrips() {
        JsonNode json = JSON.readTree("""
            {"type":"Polygon","coordinates":[[[0,0],[2,0],[2,2],[0,2],[0,0]],[[0.5,0.5],[1,0.5],[1,1],[0.5,0.5]]]}""");

        Geometry polygon = GeoJson.toGeometry(json);

        assertThat(polygon.getArea()).isEqualTo(4 - 0.125);
        assertThat(GeoJson.toJson(polygon).toString()).isEqualTo("""
            {"type":"Polygon","coordinates":[[[0.0,0.0],[2.0,0.0],[2.0,2.0],[0.0,2.0],[0.0,0.0]],\
            [[0.5,0.5],[1.0,0.5],[1.0,1.0],[0.5,0.5]]]}""");
    }

    @Test
    void pointsAndLinesAreNotAreas() {
        assertThat(GeoJson.toGeometry(JSON.readTree("{\"type\":\"Point\",\"coordinates\":[1,2]}"))).isNull();
        assertThat(GeoJson.toGeometry(null)).isNull();
    }

    @Test
    void laysOutPolygonsForKml() {
        Geometry square = GeoJson.toGeometry(JSON.readTree("""
            {"type":"MultiPolygon","coordinates":[[[[0,0],[1,0],[1,1],[0,0]]],[[[5,5],[6,5],[6,6],[5,5]]]]}"""));

        List<Map<String, Object>> polygons = Areas.kmlPolygons(square);

        assertThat(polygons).extracting(p -> p.get("outer")).containsExactly(
            "0.0000,0.0000 1.0000,0.0000 1.0000,1.0000 0.0000,0.0000",
            "5.0000,5.0000 6.0000,5.0000 6.0000,6.0000 5.0000,5.0000");
        assertThat(polygons.getFirst().get("inner")).isEqualTo(List.of());
    }
}
