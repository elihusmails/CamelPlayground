package com.elihusmails.camelplayground.incidents;

/**
 * The counts can't be read yet: Kafka Streams is starting, or rebalancing, or
 * restoring its store from the changelog. The REST API answers 503; try again soon.
 */
public class IncidentCountsNotReadyException extends RuntimeException {

    public IncidentCountsNotReadyException(String message, Throwable cause) {
        super(message, cause);
    }
}
