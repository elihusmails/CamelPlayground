package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;

import org.junit.jupiter.api.Test;

/** Plain JUnit test: no Spring or Camel needed to check the Jsoup parsing. */
class QuoteParserTest {

    private final QuoteParser parser = new QuoteParser();

    @Test
    void parsesEveryQuoteOnThePage() {
        List<Quote> quotes = parser.parse(Fixtures.read(Fixtures.QUOTES_PAGE));

        assertThat(quotes).hasSize(3);
        assertThat(quotes.getFirst()).isEqualTo(new Quote(
            "The world as we have created it is a process of our thinking. "
                + "It cannot be changed without changing our thinking.",
            "Albert Einstein",
            List.of("change", "deep-thoughts", "thinking", "world")));
        assertThat(quotes).extracting(Quote::getAuthor)
            .containsExactly("Albert Einstein", "J.K. Rowling", "Steve Martin");
    }

    @Test
    void joinsTagsForStorage() {
        Quote quote = parser.parse(Fixtures.read(Fixtures.QUOTES_PAGE)).get(1);

        assertThat(quote.getTagsCsv()).isEqualTo("abilities,choices");
    }

    @Test
    void fingerprintIdentifiesAQuoteByAuthorAndText() {
        Quote quote = new Quote("Hello.", "Me", List.of("a"));

        assertThat(quote.getFingerprint())
            .hasSize(64) // SHA-256 in hex: fits the repository's 100-character id column
            .isEqualTo(new Quote("Hello.", "Me", List.of("other", "tags")).getFingerprint())
            .isNotEqualTo(new Quote("Hello.", "You", List.of("a")).getFingerprint())
            .isNotEqualTo(new Quote("Goodbye.", "Me", List.of("a")).getFingerprint());
    }

    @Test
    void findsTheNextPageAsAnAbsoluteUrl() {
        assertThat(parser.nextPage(Fixtures.read(Fixtures.QUOTES_PAGE), "https://quotes.toscrape.com/"))
            .isEqualTo("https://quotes.toscrape.com/page/2/");
    }

    @Test
    void theLastPageHasNoNextPage() {
        // Page 2 has a Previous link, which must not be taken for Next
        assertThat(parser.nextPage(Fixtures.read(Fixtures.QUOTES_PAGE_2), "https://quotes.toscrape.com/page/2/"))
            .isNull();
    }

    @Test
    void returnsEmptyListWhenPageHasNoQuotes() {
        assertThat(parser.parse("<html><body><p>No quotes here</p></body></html>")).isEmpty();
    }

    @Test
    void stripsCurlyQuoteMarks() {
        assertThat(QuoteParser.stripCurlyQuotes("“Hello.”")).isEqualTo("Hello.");
    }
}
