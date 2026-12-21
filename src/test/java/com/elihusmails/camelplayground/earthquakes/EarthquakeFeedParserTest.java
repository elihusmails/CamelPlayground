package com.elihusmails.camelplayground.earthquakes;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.junit.jupiter.api.Test;

/** Plain JUnit: the GeoJSON parsing on its own, against a saved copy of the real feed. */
class EarthquakeFeedParserTest {

    private final EarthquakeFeedParser parser = new EarthquakeFeedParser();

    @Test
    void readsHowManyPeopleFeltIt() {
        // Nobody had reported the fixture's events; the first one, as if 37 people had
        String feed = Fixtures.read(Fixtures.EARTHQUAKES_FEED).replaceFirst("\"felt\": null", "\"felt\": 37");

        assertThat(parser.parse(feed)).extracting(Earthquake::felt).containsExactly(37, null, null);
    }

    @Test
    void parsesEveryFeatureOfTheFeed() {
        List<Earthquake> quakes = parser.parse(Fixtures.read(Fixtures.EARTHQUAKES_FEED));

        assertThat(quakes).extracting(Earthquake::id).containsExactly("us7000u78j", "pr71541838", "ci41592288");
        assertThat(quakes.getFirst()).isEqualTo(new Earthquake("us7000u78j", 5.7, "mww",
            "252 km SE of Masohi, Indonesia", Instant.ofEpochMilli(1797660181622L),
            Instant.ofEpochMilli(1797667901802L), 130.4188, -5.059, 10.0, "reviewed", "earthquake",
            "https://earthquake.usgs.gov/earthquakes/eventpage/us7000u78j", "green", false, null));
    }

    @Test
    void readsGeoJsonCoordinatesAsLongitudeLatitudeDepth() {
        Earthquake california = parser.parse(Fixtures.read(Fixtures.EARTHQUAKES_FEED)).get(2);

        assertThat(california.longitude()).isEqualTo(-117.23533);
        assertThat(california.latitude()).isEqualTo(33.99733);
        assertThat(california.depthKm()).isEqualTo(11.64);
        assertThat(california.alert()).isNull();
    }

    @Test
    void keepsMissingFieldsAsNullsForThePersistRouteToReject() {
        List<Earthquake> quakes = parser.parse("""
            {"type": "FeatureCollection", "features": [
              {"type": "Feature", "id": "x1", "properties": {"mag": null, "time": 1000, "updated": 2000},
               "geometry": null}
            ]}""");

        Earthquake quake = quakes.getFirst();
        assertThat(quake.magnitude()).isNull();
        assertThat(quake.longitude()).isNull();
        assertThat(quake.time()).isEqualTo(Instant.ofEpochMilli(1000));
    }

    @Test
    void aRevisionHasADifferentKey() {
        Earthquake quake = parser.parse(Fixtures.read(Fixtures.EARTHQUAKES_FEED)).getFirst();
        Earthquake revised = new Earthquake(quake.id(), 5.8, quake.magnitudeType(), quake.place(), quake.time(),
            quake.updated().plusSeconds(60), quake.longitude(), quake.latitude(), quake.depthKm(),
            quake.status(), quake.type(), quake.url(), quake.alert(), quake.tsunami(), quake.felt());

        assertThat(quake.revisionKey()).isEqualTo("us7000u78j@1797667901802");
        assertThat(revised.revisionKey()).isNotEqualTo(quake.revisionKey());
    }
}
