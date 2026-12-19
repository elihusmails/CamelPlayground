package com.elihusmails.camelplayground.quotes;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

/**
 * A quote as saved in the {@code quotes} table, as the REST API returns it:
 * {@code {"id": 1, "text": ..., "author": ..., "tags": [...], "scrapedAt": "2026-12-18T22:44:29"}}.
 */
public record StoredQuote(long id, String text, String author, List<String> tags, LocalDateTime scrapedAt) {

    /** One row from camel-sql (column name to value) as a StoredQuote. */
    public static StoredQuote fromRow(Map<String, Object> row) {
        String tags = (String) row.get("tags");
        return new StoredQuote(
            ((Number) row.get("id")).longValue(),
            (String) row.get("text"),
            (String) row.get("author"),
            tags == null || tags.isEmpty() ? List.of() : Arrays.asList(tags.split(",")),
            toLocalDateTime(row.get("scraped_at")));
    }

    public static List<StoredQuote> fromRows(List<Map<String, Object>> rows) {
        return rows.stream().map(StoredQuote::fromRow).toList();
    }

    private static LocalDateTime toLocalDateTime(Object value) {
        return switch (value) {
            case null -> null;
            case Timestamp timestamp -> timestamp.toLocalDateTime();
            case LocalDateTime dateTime -> dateTime;
            default -> throw new IllegalStateException("Unexpected scraped_at value: " + value.getClass());
        };
    }
}
