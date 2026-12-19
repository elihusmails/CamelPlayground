package com.elihusmails.camelplayground.quotes;

/**
 * A quote that can never be saved however often it is retried, such as one with
 * no text or no author. The persist route sends it to the dead-letter topic
 * straight away instead of retrying it.
 */
public class InvalidQuoteException extends IllegalArgumentException {

    public InvalidQuoteException(String message) {
        super(message);
    }
}
