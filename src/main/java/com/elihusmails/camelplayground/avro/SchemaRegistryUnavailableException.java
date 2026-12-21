package com.elihusmails.camelplayground.avro;

/**
 * Schema Registry couldn't be reached, or failed, while looking up the schema a
 * message was written with. It may pass, so the message is retried like a save
 * while the database is down (see AtLeastOnceRouteBuilder), and never dead-lettered.
 */
public class SchemaRegistryUnavailableException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public SchemaRegistryUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
