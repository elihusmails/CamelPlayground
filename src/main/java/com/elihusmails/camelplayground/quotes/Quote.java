package com.elihusmails.camelplayground.quotes;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * One quote scraped from quotes.toscrape.com.
 * A plain class with getters (rather than a record) so Camel's simple
 * language can read fields as {@code ${body.text}} in the SQL insert.
 *
 * Travels over Kafka as JSON: {@code {"text": ..., "author": ..., "tags": [...]}}.
 * The Jackson annotations tell it which constructor to use when reading JSON
 * back into a Quote, and to leave the derived {@code tagsCsv} out of the JSON.
 */
public class Quote {

    private final String text;
    private final String author;
    private final List<String> tags;

    @JsonCreator
    public Quote(@JsonProperty("text") String text,
                 @JsonProperty("author") String author,
                 @JsonProperty("tags") List<String> tags) {
        this.text = text;
        this.author = author;
        this.tags = tags == null ? List.of() : List.copyOf(tags);
    }

    public String getText() {
        return text;
    }

    public String getAuthor() {
        return author;
    }

    public List<String> getTags() {
        return tags;
    }

    /** Tags joined with commas, for the single {@code tags} column. */
    @JsonIgnore
    public String getTagsCsv() {
        return String.join(",", tags);
    }

    /**
     * A SHA-256 of the author and text, in hex: identifies the quote for the scrape
     * route's idempotent consumer. Hashed because the repository's id column holds
     * at most 100 characters, and some quotes are longer than that.
     */
    @JsonIgnore
    public String getFingerprint() {
        try {
            MessageDigest sha256 = MessageDigest.getInstance("SHA-256");
            byte[] hash = sha256.digest((author + "\n" + text).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("Every JVM has SHA-256", e);
        }
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Quote q
            && text.equals(q.text) && author.equals(q.author) && tags.equals(q.tags);
    }

    @Override
    public int hashCode() {
        return Objects.hash(text, author, tags);
    }

    @Override
    public String toString() {
        return "Quote[author=" + author + ", text=" + text + ", tags=" + tags + "]";
    }
}
