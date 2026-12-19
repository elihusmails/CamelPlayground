package com.elihusmails.camelplayground.quotes;

import java.util.List;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.springframework.stereotype.Component;

/**
 * Turns the HTML of a quotes.toscrape.com page into {@link Quote} objects.
 * Pure Java with no Camel types, so it can be unit tested on its own.
 */
@Component("quoteParser")
public class QuoteParser {

    public List<Quote> parse(String html) {
        Document doc = Jsoup.parse(html);
        return doc.select("div.quote").stream()
            .map(QuoteParser::toQuote)
            .toList();
    }

    private static Quote toQuote(Element div) {
        String text = stripCurlyQuotes(div.selectFirst("span.text").text());
        String author = div.selectFirst("small.author").text();
        List<String> tags = div.select("a.tag").eachText();
        return new Quote(text, author, tags);
    }

    /** The site wraps each quote in “ ” characters; store just the words. */
    static String stripCurlyQuotes(String s) {
        return s.replaceAll("^[“\"]+|[”\"]+$", "").strip();
    }
}
