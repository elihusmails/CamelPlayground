package com.elihusmails.camelplayground.quotes;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;

/** Loads saved HTML pages from src/test/resources/fixtures. */
public final class Fixtures {

    /** The first page: 3 quotes and a Next link to /page/2/. */
    public static final String QUOTES_PAGE = "fixtures/quotes-page.html";
    /** The last page: 2 quotes and no Next link. */
    public static final String QUOTES_PAGE_2 = "fixtures/quotes-page-2.html";

    /** Three real events from the USGS past-day feed: M 5.7 Indonesia, M 3.0 Puerto Rico, M 1.1 California. */
    public static final String EARTHQUAKES_FEED = "fixtures/earthquakes-day.geojson";

    /** The site's first URL, as scraper.url has it. */
    public static final String SITE_URL = "https://quotes.toscrape.com/";
    public static final String PAGE_2_URL = SITE_URL + "page/2/";

    private Fixtures() {
    }

    /**
     * A two-page stand-in for the site: the saved page for {@code url}. Route tests
     * swap the scrape route's HTTP call for this.
     */
    public static String pageAt(String url) {
        return switch (url) {
            case SITE_URL -> read(QUOTES_PAGE);
            case PAGE_2_URL -> read(QUOTES_PAGE_2);
            default -> throw new IllegalArgumentException("No saved page for " + url);
        };
    }

    public static String read(String path) {
        try (InputStream in = Fixtures.class.getClassLoader().getResourceAsStream(path)) {
            if (in == null) {
                throw new IllegalArgumentException("No fixture at " + path);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
