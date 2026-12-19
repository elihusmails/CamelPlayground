package com.elihusmails.camelplayground.earthquakes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import com.elihusmails.camelplayground.geo.BoundingBox;
import org.junit.jupiter.api.Test;

class EarthquakeQueryTest {

    @Test
    void withNoParametersCoversTheWholeGlobeForADay() {
        EarthquakeQuery query = EarthquakeQuery.parse(null, null, null, null);

        assertThat(query).isEqualTo(new EarthquakeQuery(BoundingBox.WORLD, null, 24, 500));
        assertThat(query.crossesAntimeridian()).isFalse();
    }

    @Test
    void readsGoogleEarthsBoundingBox() {
        EarthquakeQuery query = EarthquakeQuery.parse("-125.5,32,-114,42.25", "2.5", "48", "100");

        assertThat(query).isEqualTo(new EarthquakeQuery(new BoundingBox(-125.5, 32, -114, 42.25), 2.5, 48, 100));
    }

    @Test
    void anAreaWhoseWestIsEastOfItsEastCrossesTheAntimeridian() {
        // Fiji to Samoa: from 170 E across 180 to 170 W
        assertThat(EarthquakeQuery.parse("170,-25,-170,-10", null, null, null).crossesAntimeridian()).isTrue();
    }

    @Test
    void turnsHoursIntoASinceTime() {
        Instant now = Instant.parse("2026-12-19T12:00:00Z");

        assertThat(EarthquakeQuery.parse(null, null, "6", null).toSqlParameters(now))
            .containsEntry("since", OffsetDateTime.of(2026, 12, 19, 6, 0, 0, 0, ZoneOffset.UTC))
            .containsEntry("minMagnitude", null)
            .containsEntry("limit", 500);
    }

    @Test
    void passesItsFiltersOnButNotTheArea() {
        assertThat(EarthquakeQuery.parse("1,2,3,4", "4.5", "12", "50").filtersAsQueryString())
            .isEqualTo("hours=12&limit=50&minMagnitude=4.5");
    }

    @Test
    void rejectsBadParameters() {
        assertThatThrownBy(() -> EarthquakeQuery.parse("1,2,3", null, null, null))
            .hasMessage("bbox must be west,south,east,north, not '1,2,3'");
        assertThatThrownBy(() -> EarthquakeQuery.parse("-200,0,10,10", null, null, null))
            .hasMessage("bbox west must be a number from -180 to 180, not '-200'");
        assertThatThrownBy(() -> EarthquakeQuery.parse("0,50,10,40", null, null, null))
            .hasMessageContaining("south");
        assertThatThrownBy(() -> EarthquakeQuery.parse(null, "big", null, null))
            .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EarthquakeQuery.parse(null, null, "0", null))
            .hasMessage("hours must be a whole number from 1 to 720, not '0'");
        assertThatThrownBy(() -> EarthquakeQuery.parse(null, null, null, "9999"))
            .hasMessage("limit must be a whole number from 1 to 5000, not '9999'");
    }
}
