package com.elihusmails.camelplayground.routes;

import java.util.Locale;
import java.util.Map;

import com.elihusmails.camelplayground.quotes.StoredQuote;
import org.apache.camel.Exchange;
import org.apache.camel.Message;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.model.rest.RestBindingMode;
import org.apache.camel.model.rest.RestParamType;
import org.springframework.stereotype.Component;

/**
 * A read-only REST API over the saved quotes, written with Camel's REST DSL:
 * <ul>
 *   <li>{@code GET /api/quotes?tag=love&author=Jane%20Austen&limit=20}: newest first;
 *       every parameter is optional.</li>
 *   <li>{@code GET /api/quotes/{id}}: one quote, or 404.</li>
 * </ul>
 * The REST DSL only declares the endpoints; each one hands off to a direct: route
 * that does the work, so those routes can be tested and reused on their own.
 * Camel inlines each direct: route into its endpoint, so find-quotes and get-quote
 * are the routes that serve the requests (and that metrics and health name).
 * Requests are served by the platform-http component, which on Spring Boot runs
 * on Spring MVC's embedded server ({@code server.port}, 8080 by default).
 * Binding mode json turns the routes' Java results into JSON responses.
 *
 * The same declarations describe the API: {@code /api/openapi.json} is an OpenAPI 3
 * document generated from them, and {@code /api-docs.html} shows it in Swagger UI.
 */
@Component
public class QuotesRestRoute extends RouteBuilder {

    public static final String FIND_ROUTE_ID = "find-quotes";
    public static final String GET_ROUTE_ID = "get-quote";

    static final int DEFAULT_LIMIT = 20;
    static final int MAXIMUM_LIMIT = 100;

    private static final String COLUMNS = "SELECT id, text, author, tags, scraped_at FROM quotes ";

    /**
     * A filter that is not given matches every row. The CASTs tell Postgres what type
     * a null parameter has. Tags are stored as "a,b,c", so a tag matches when ",tag,"
     * appears in ",a,b,c,".
     */
    static final String FIND_SQL = "sql:" + COLUMNS
        + "WHERE (CAST(:#${header.tag} AS VARCHAR) IS NULL"
        + "       OR POSITION(',' || CAST(:#${header.tag} AS VARCHAR) || ',' IN ',' || tags || ',') > 0)"
        + "  AND (CAST(:#${header.author} AS VARCHAR) IS NULL"
        + "       OR LOWER(author) = LOWER(CAST(:#${header.author} AS VARCHAR)))"
        + " ORDER BY scraped_at DESC, id DESC"
        + " LIMIT :#${header.limit}";

    static final String GET_SQL = "sql:" + COLUMNS + "WHERE id = :#${header.id}?outputType=SelectOne";

    @Override
    public void configure() {
        restConfiguration()
            .component("platform-http")
            // camel-openapi-java describes the rest() endpoints below as OpenAPI 3,
            // here; static/api-docs.html shows it in Swagger UI
            .apiContextPath("/api/openapi.json")
            // Name the route that serves the document, rather than leave it "route1"
            .apiContextRouteId("rest-openapi")
            // Give the document's server as the address it was fetched from (the Host
            // header, or X-Forwarded-Host and -Proto behind a proxy). Without this it is
            // http://0.0.0.0, and the browser blocks Swagger UI's requests as cross-origin.
            .useXForwardHeaders(true)
            .apiProperty("api.title", "CamelPlayground")
            .apiProperty("api.description",
                "Quotes scraped from quotes.toscrape.com, and USGS earthquakes, NWS weather alerts, "
                    + "NASA FIRMS fires and the ISS position, as JSON and as KML for Google Earth")
            .apiProperty("api.version", "1")
            .bindingMode(RestBindingMode.json)
            // By default binding leaves bodies of 4xx/5xx responses alone; make the
            // {"error": ...} maps below JSON too
            .skipBindingOnErrorCode(false);

        // A bad parameter, such as limit=lots: answer 400 with what was wrong
        onException(IllegalArgumentException.class)
            .handled(true)
            .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(400))
            .setBody(exchange -> Map.of("error", exchange.getProperty(Exchange.EXCEPTION_CAUGHT,
                Exception.class).getMessage()));

        rest("/api/quotes")
            .get()
                .description("Saved quotes, newest first")
                .param().name("tag").type(RestParamType.query).required(false)
                    .description("Only quotes with this tag").endParam()
                .param().name("author").type(RestParamType.query).required(false)
                    .description("Only quotes by this author (case ignored)").endParam()
                .param().name("limit").type(RestParamType.query).required(false)
                    .defaultValue(String.valueOf(DEFAULT_LIMIT))
                    .description("At most this many, 1 to " + MAXIMUM_LIMIT).endParam()
                .outType(StoredQuote[].class)
                .responseMessage("200", "The quotes, possibly none")
                .responseMessage("400", "A bad parameter, such as a limit out of range")
                .to("direct:" + FIND_ROUTE_ID)
            .get("/{id}")
                .description("One saved quote")
                .param().name("id").type(RestParamType.path).dataType("integer")
                    .description("The quote's id").endParam()
                .outType(StoredQuote.class)
                .responseMessage("200", "The quote")
                .responseMessage("400", "An id that is not a number")
                .responseMessage("404", "No quote with that id")
                .to("direct:" + GET_ROUTE_ID);

        from("direct:" + FIND_ROUTE_ID)
            .routeId(FIND_ROUTE_ID)
            .process(QuotesRestRoute::readFilters)
            .to(FIND_SQL).id("select-quotes")
            .bean(StoredQuote.class, "fromRows");

        from("direct:" + GET_ROUTE_ID)
            .routeId(GET_ROUTE_ID)
            .process(exchange -> exchange.getIn().setHeader("id", parseId(exchange.getIn())))
            .to(GET_SQL).id("select-quote")
            .choice()
                .when(header("CamelSqlRowCount").isEqualTo(0))
                    .setHeader(Exchange.HTTP_RESPONSE_CODE, constant(404))
                    .setBody(exchange -> Map.of("error",
                        "No quote with id " + exchange.getIn().getHeader("id")))
                .otherwise()
                    .bean(StoredQuote.class, "fromRow")
            .end();
    }

    /**
     * Turns the query parameters (which arrive as headers) into the SQL's parameters:
     * blank filters become null, which matches everything, and tags are lower case,
     * as QuoteNormalizer stored them.
     */
    static void readFilters(Exchange exchange) {
        Message in = exchange.getIn();
        String tag = blankToNull(in.getHeader("tag", String.class));
        in.setHeader("tag", tag == null ? null : tag.toLowerCase(Locale.ROOT));
        in.setHeader("author", blankToNull(in.getHeader("author", String.class)));
        in.setHeader("limit", parseLimit(in.getHeader("limit", String.class)));
    }

    static int parseLimit(String limit) {
        if (limit == null || limit.isBlank()) {
            return DEFAULT_LIMIT;
        }
        try {
            int value = Integer.parseInt(limit.strip());
            if (value >= 1 && value <= MAXIMUM_LIMIT) {
                return value;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(
            "limit must be a whole number from 1 to " + MAXIMUM_LIMIT + ", not '" + limit + "'");
    }

    private static long parseId(Message in) {
        String id = in.getHeader("id", String.class);
        try {
            return Long.parseLong(id);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("id must be a whole number, not '" + id + "'");
        }
    }

    private static String blankToNull(String s) {
        return s == null || s.isBlank() ? null : s.strip();
    }
}
