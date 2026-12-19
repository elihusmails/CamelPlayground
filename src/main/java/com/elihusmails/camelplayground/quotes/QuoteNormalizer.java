package com.elihusmails.camelplayground.quotes;

import java.util.List;
import java.util.Locale;

import org.springframework.stereotype.Component;

/**
 * The "transform" step of the consumer route: tidies a Quote read off Kafka
 * before it is saved. Collapses runs of whitespace in the text and author,
 * and lower-cases, de-duplicates and sorts the tags so the same quote always
 * produces the same row.
 *
 * Pure Java with no Camel types, so it can be unit tested on its own.
 */
@Component("quoteNormalizer")
public class QuoteNormalizer {

    public Quote normalize(Quote quote) {
        List<String> tags = quote.getTags().stream()
            .map(QuoteNormalizer::squash)
            .map(tag -> tag.toLowerCase(Locale.ROOT))
            .filter(tag -> !tag.isEmpty())
            .distinct()
            .sorted()
            .toList();
        return new Quote(squash(quote.getText()), squash(quote.getAuthor()), tags);
    }

    private static String squash(String s) {
        return s == null ? "" : s.strip().replaceAll("\\s+", " ");
    }
}
