package com.elihusmails.camelplayground.earthquakes;

import org.springframework.stereotype.Component;

/**
 * The persist route's check before saving: an earthquake with no id, no time or
 * no position on the globe can never be saved or shown on a map, so it is rejected
 * with an {@link InvalidEarthquakeException} (and dead-lettered).
 */
@Component("earthquakeValidator")
public class EarthquakeValidator {

    public Earthquake validate(Earthquake quake) {
        if (quake.id() == null || quake.id().isBlank()) {
            throw new InvalidEarthquakeException("Earthquake has no id: " + quake);
        }
        if (quake.time() == null || quake.updated() == null) {
            throw new InvalidEarthquakeException("Earthquake " + quake.id() + " has no time or updated time");
        }
        if (quake.longitude() == null || quake.longitude() < -180 || quake.longitude() > 180
                || quake.latitude() == null || quake.latitude() < -90 || quake.latitude() > 90) {
            throw new InvalidEarthquakeException("Earthquake " + quake.id() + " has no valid position: "
                + quake.longitude() + ", " + quake.latitude());
        }
        return quake;
    }
}
