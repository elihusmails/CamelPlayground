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

    /**
     * The absolute URL of the page after this one, from the pager's Next link, or
     * null on the last page. {@code pageUrl} is the page's own URL, to resolve the
     * link (which is relative, such as {@code /page/2/}) against.
     */
    public String nextPage(String html, String pageUrl) {
        Element next = Jsoup.parse(html, pageUrl).selectFirst("ul.pager li.next a[href]");
        return next == null ? null : next.absUrl("href");
    }

    // expectFirst, not selectFirst: if the site's markup changes, fail with a
    // message naming the missing element instead of a bare NullPointerException
    private static Quote toQuote(Element div) {
        String text = stripCurlyQuotes(div.expectFirst("span.text").text());
        String author = div.expectFirst("small.author").text();
        List<String> tags = div.select("a.tag").eachText();
        return new Quote(text, author, tags);
    }

    /** The site wraps each quote in “ ” characters; store just the words. */
    static String stripCurlyQuotes(String s) {
        return s.replaceAll("^[“\"]+|[”\"]+$", "").strip();
    }
}
