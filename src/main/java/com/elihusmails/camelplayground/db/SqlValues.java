package com.elihusmails.camelplayground.db;

import java.sql.Timestamp;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

/**
 * Conversions between Java values and SQL parameters and columns, the same on
 * Postgres and H2.
 */
public final class SqlValues {

    private SqlValues() {
    }

    /** An Instant as a TIMESTAMP WITH TIME ZONE parameter, in UTC. */
    public static OffsetDateTime timestamp(Instant instant) {
        return instant == null ? null : instant.atOffset(ZoneOffset.UTC);
    }

    /** A TIMESTAMP WITH TIME ZONE column: Postgres returns a Timestamp, H2 an OffsetDateTime. */
    public static Instant instant(Object value) {
        return switch (value) {
            case null -> null;
            case Timestamp timestamp -> timestamp.toInstant();
            case OffsetDateTime dateTime -> dateTime.toInstant();
            case Instant instant -> instant;
            default -> throw new IllegalStateException("Unexpected timestamp value: " + value.getClass());
        };
    }

    /** A numeric column, which may come back as any Number. */
    public static Double number(Object value) {
        return value == null ? null : ((Number) value).doubleValue();
    }
}
