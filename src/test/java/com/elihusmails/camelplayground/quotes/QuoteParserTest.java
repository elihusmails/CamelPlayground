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
    void returnsEmptyListWhenPageHasNoQuotes() {
        assertThat(parser.parse("<html><body><p>No quotes here</p></body></html>")).isEmpty();
    }

    @Test
    void stripsCurlyQuoteMarks() {
        assertThat(QuoteParser.stripCurlyQuotes("“Hello.”")).isEqualTo("Hello.");
    }
}
