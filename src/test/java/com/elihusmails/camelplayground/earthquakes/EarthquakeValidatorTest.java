package com.elihusmails.camelplayground.earthquakes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;

import org.junit.jupiter.api.Test;

class EarthquakeValidatorTest {

    private final EarthquakeValidator validator = new EarthquakeValidator();

    @Test
    void acceptsAnEarthquakeWithIdTimesAndPosition() {
        Earthquake quake = at("ok1", -117.2, 34.0);

        assertThat(validator.validate(quake)).isSameAs(quake);
    }

    @Test
    void rejectsOneWithNoIdOrPosition() {
        assertThatThrownBy(() -> validator.validate(at(" ", 0.0, 0.0)))
            .isInstanceOf(InvalidEarthquakeException.class).hasMessageContaining("no id");
        assertThatThrownBy(() -> validator.validate(at("x", null, 10.0)))
            .isInstanceOf(InvalidEarthquakeException.class).hasMessageContaining("no valid position");
        assertThatThrownBy(() -> validator.validate(at("x", 10.0, 95.0)))
            .isInstanceOf(InvalidEarthquakeException.class).hasMessageContaining("no valid position");
    }

    static Earthquake at(String id, Double longitude, Double latitude) {
        Instant now = Instant.now();
        return new Earthquake(id, 2.0, "ml", "Somewhere", now, now, longitude, latitude, 5.0,
            "automatic", "earthquake", null, null, false, null);
    }
}
