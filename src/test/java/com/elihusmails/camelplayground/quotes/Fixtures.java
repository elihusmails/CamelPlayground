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

    /** A real answer from wheretheiss.at: the ISS over the South Atlantic at 2026-12-19T22:54:05Z. */
    public static final String ISS_NOW = "fixtures/iss-now.json";

    /**
     * Three real NWS alerts: a Flood Warning in Florida with its own polygon, a Winter
     * Storm Warning for two Washington forecast zones (WAZ035, WAZ036) and a High Surf
     * Advisory for two Oregon ones (ORZ021, ORZ022), neither with a polygon.
     */
    public static final String WEATHER_ALERTS = "fixtures/weather-alerts.geojson";

    /**
     * Five real MODIS detections from NASA FIRMS, from 2026-12-18; the third, in
     * Western Australia, was the most intense of the day at 1,087.6 MW.
     */
    public static final String FIRES_MODIS = "fixtures/fires-modis.csv";

    /** Two real VIIRS detections, from NOAA-20. */
    public static final String FIRES_VIIRS = "fixtures/fires-viirs.csv";

    /**
     * A stand-in for the Oneida County 911 Center's live activity feed: the real
     * page's table markup with made-up incidents. Seven rows, five readable: a
     * cardiac arrest and a noise complaint in Utica, a structure fire in Rome, a sick
     * person in Yorkville and a crash in Floyd (all on 2026-12-20, 3:05 to 4:35 pm
     * Eastern, with an alarm in Utica at 3:05); one with no coordinates; one broken.
     */
    public static final String INCIDENTS_PAGE = "fixtures/oneida-911-feed.html";

    /** The feed page with no incident table, as a redesign might leave it. */
    public static final String INCIDENTS_PAGE_NO_TABLE = "fixtures/oneida-911-no-table.html";

    /** The NWS's answer for a forecast zone, such as "WAZ035": its name and outline. */
    public static String weatherZone(String zone) {
        return read("fixtures/weather-zone-" + zone + ".json");
    }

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
