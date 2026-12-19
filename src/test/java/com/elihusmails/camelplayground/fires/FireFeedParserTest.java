package com.elihusmails.camelplayground.fires;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.junit.jupiter.api.Test;

class FireFeedParserTest {

    private final FireFeedParser parser = new FireFeedParser();

    @Test
    void readsMODISDetections() {
        List<FireDetection> fires = parser.parse(Fixtures.read(Fixtures.FIRES_MODIS));

        assertThat(fires).hasSize(5);
        assertThat(fires.get(2)).isEqualTo(new FireDetection("A 2026-12-18T07:39Z -21.01662,129.96426",
            -21.01662, 129.96426, Instant.parse("2026-12-18T07:39:00Z"), "A", "MODIS", "100", 453.37, 1087.61, "D"));
    }

    @Test
    void readsVIIRSDetections() {
        List<FireDetection> fires = parser.parse(Fixtures.read(Fixtures.FIRES_VIIRS));

        assertThat(fires).extracting(FireDetection::instrument).containsOnly("VIIRS");
        FireDetection first = fires.getFirst();
        assertThat(first.id()).isEqualTo("N20 2026-12-18T00:00Z 17.87132,33.8353");
        assertThat(first.confidence()).isEqualTo("nominal");
        assertThat(first.brightnessK()).isEqualTo(296.16);
    }

    @Test
    void skipsALineThatDoesNotParse() {
        String csv = Fixtures.read(Fixtures.FIRES_MODIS) + "not,a,detection\n";

        assertThat(parser.parse(csv)).hasSize(5);
    }

    @Test
    void refusesAFileThatIsNotFromFirms() {
        assertThatThrownBy(() -> parser.parse("<html>Service unavailable</html>"))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageStartingWith("Not a FIRMS file: no latitude column");
    }
}
