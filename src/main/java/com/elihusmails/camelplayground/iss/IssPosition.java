package com.elihusmails.camelplayground.iss;

import java.time.Instant;

/**
 * Where the International Space Station was at one moment, as wheretheiss.at gives it.
 *
 * @param timestamp   when, to the second
 * @param latitude    of the point on the ground below it, in degrees
 * @param longitude   likewise, -180 to 180
 * @param altitudeKm  height above sea level, about 420 km
 * @param velocityKmh speed, about 27,600 km/h
 * @param visibility  "daylight" when the ISS is in sunlight, "eclipsed" in Earth's shadow
 */
public record IssPosition(Instant timestamp, double latitude, double longitude, double altitudeKm,
                          double velocityKmh, String visibility) {
}
