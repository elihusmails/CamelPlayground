package com.elihusmails.camelplayground.incidents;

/** An incident that can never be saved: no id, time or type, or an impossible position. */
public class InvalidIncidentException extends IllegalArgumentException {

    public InvalidIncidentException(String message) {
        super(message);
    }
}
