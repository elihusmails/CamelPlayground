package com.elihusmails.camelplayground.fires;

/** A fire detection that can never be saved: no id or time, or an impossible position. */
public class InvalidFireException extends IllegalArgumentException {

    public InvalidFireException(String message) {
        super(message);
    }
}
