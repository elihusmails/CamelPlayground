package com.elihusmails.camelplayground.avro;

/**
 * A Kafka message that can never be read as Avro: not in Schema Registry's format,
 * written with a schema the registry doesn't have, or not matching its schema.
 * Reading it again won't help, so it is dead-lettered at once.
 */
public class UnreadableMessageException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public UnreadableMessageException(String message) {
        super(message);
    }

    public UnreadableMessageException(String message, Throwable cause) {
        super(message, cause);
    }
}
