package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;

import org.junit.jupiter.api.Test;

/** Plain JUnit, no Spring or Camel: the transform step on its own. */
class QuoteNormalizerTest {

    private final QuoteNormalizer normalizer = new QuoteNormalizer();

    @Test
    void collapsesWhitespaceInTextAndAuthor() {
        Quote quote = normalizer.normalize(
            new Quote(" Be\n  yourself. ", "Oscar   Wilde ", List.of()));

        assertThat(quote.getText()).isEqualTo("Be yourself.");
        assertThat(quote.getAuthor()).isEqualTo("Oscar Wilde");
    }

    @Test
    void lowerCasesDeduplicatesAndSortsTags() {
        Quote quote = normalizer.normalize(
            new Quote("t", "a", List.of("World", "change", " world ", "")));

        assertThat(quote.getTags()).containsExactly("change", "world");
    }

    @Test
    void rejectsAQuoteWithNoText() {
        assertThatThrownBy(() -> normalizer.normalize(new Quote(" \n ", "Someone", List.of())))
            .isInstanceOf(InvalidQuoteException.class)
            .hasMessageContaining("no text");
    }

    @Test
    void rejectsAQuoteWithNoAuthor() {
        assertThatThrownBy(() -> normalizer.normalize(new Quote("Words.", null, List.of())))
            .isInstanceOf(InvalidQuoteException.class)
            .hasMessageContaining("no author");
    }

    @Test
    void leavesATidyQuoteUnchanged() {
        Quote tidy = new Quote("Simple.", "Someone", List.of("a", "b"));

        assertThat(normalizer.normalize(tidy)).isEqualTo(tidy);
    }
}
