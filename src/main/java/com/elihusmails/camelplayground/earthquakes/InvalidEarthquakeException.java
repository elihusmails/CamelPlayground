package com.elihusmails.camelplayground.earthquakes;

/**
 * An earthquake that can never be saved however often it is retried, such as one
 * with no position. The persist route dead-letters it straight away.
 */
public class InvalidEarthquakeException extends IllegalArgumentException {

    public InvalidEarthquakeException(String message) {
        super(message);
    }
}
