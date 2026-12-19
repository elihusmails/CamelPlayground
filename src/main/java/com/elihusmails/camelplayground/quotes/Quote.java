package com.elihusmails.camelplayground.quotes;

import java.util.List;
import java.util.Objects;

/**
 * One quote scraped from quotes.toscrape.com.
 * A plain class with getters (rather than a record) so Camel's simple
 * language can read fields as {@code ${body.text}} in the SQL insert.
 */
public class Quote {

    private final String text;
    private final String author;
    private final List<String> tags;

    public Quote(String text, String author, List<String> tags) {
        this.text = text;
        this.author = author;
        this.tags = List.copyOf(tags);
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
    public String getTagsCsv() {
        return String.join(",", tags);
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
