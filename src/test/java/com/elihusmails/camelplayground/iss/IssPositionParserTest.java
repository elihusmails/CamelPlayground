package com.elihusmails.camelplayground.iss;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.junit.jupiter.api.Test;

class IssPositionParserTest {

    private final IssPositionParser parser = new IssPositionParser();

    @Test
    void readsARealAnswer() {
        IssPosition position = parser.parse(Fixtures.read(Fixtures.ISS_NOW));

        assertThat(position).isEqualTo(new IssPosition(Instant.parse("2026-12-19T22:54:05Z"),
            -40.766503827527, -14.158953199064, 434.58224526405, 27534.103324825, "daylight"));
    }

    @Test
    void refusesAnAnswerWithNoPosition() {
        assertThatThrownBy(() -> parser.parse("""
            {"error":"Too Many Requests","status":429}"""))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageStartingWith("No timestamp in the ISS position");
    }

    @Test
    void visibilityIsOptional() {
        IssPosition position = parser.parse("""
            {"latitude":1,"longitude":2,"altitude":420,"velocity":27600,"timestamp":1797720845}""");

        assertThat(position.visibility()).isNull();
    }
}
