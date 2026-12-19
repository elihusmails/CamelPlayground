package com.elihusmails.camelplayground.weather;

/** A weather alert that can never be saved: no id, event, severity or times. */
public class InvalidWeatherAlertException extends IllegalArgumentException {

    public InvalidWeatherAlertException(String message) {
        super(message);
    }
}
