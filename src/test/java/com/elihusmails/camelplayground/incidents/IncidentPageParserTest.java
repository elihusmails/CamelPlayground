package com.elihusmails.camelplayground.incidents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.List;

import com.elihusmails.camelplayground.quotes.Fixtures;
import org.junit.jupiter.api.Test;

class IncidentPageParserTest {

    private final IncidentPageParser parser = new IncidentPageParser();

    @Test
    void readsEachIncidentWithItsPlaceAndTime() {
        IncidentPageParser.Page page = parser.parse(Fixtures.read(Fixtures.INCIDENTS_PAGE));

        assertThat(page.incidents()).extracting(Incident::sequenceNo).containsExactly(
            "2026-00041001", "2026-00041000", "2026-00024010", "2026-00000530", "2026-00016900", "2026-00041002");
        Incident arrest = page.incidents().getFirst();
        // 4:35 pm Eastern Standard Time is 21:35 UTC
        assertThat(arrest.createdAt()).isEqualTo(Instant.parse("2026-12-20T21:35:00Z"));
        assertThat(arrest.id()).isEqualTo("2026-00041001@2026-12-20T21:35:00Z");
        assertThat(arrest.status()).isEqualTo("In Progress");
        assertThat(arrest.type()).isEqualTo("09E01-CARDIAC ARREST");
        assertThat(arrest.agencies()).isEqualTo("Utica Fire Department");
        assertThat(arrest.location()).isEqualTo("PARKWAY EAST, UTICA");
        assertThat(arrest.town()).isEqualTo("UTICA");
        assertThat(arrest.category()).isEqualTo(IncidentCategory.MEDICAL);
        assertThat(arrest.latitude()).isEqualTo(43.0841);
        assertThat(arrest.longitude()).isEqualTo(-75.2312);
    }

    @Test
    void worksOutEachCategory() {
        List<Incident> incidents = parser.parse(Fixtures.read(Fixtures.INCIDENTS_PAGE)).incidents();

        assertThat(incidents).extracting(Incident::category).containsExactly(
            IncidentCategory.MEDICAL,   // 09E01: a medical protocol
            IncidentCategory.POLICE,    // Utica Police Department
            IncidentCategory.FIRE,      // Rome Fire Department first
            IncidentCategory.MEDICAL,   // 26B01, though a fire department went first
            IncidentCategory.POLICE,    // New York State Police
            IncidentCategory.POLICE);
        assertThat(incidents.get(2).town()).isEqualTo("ROME INSIDE");
    }

    @Test
    void skipsRowsItCantReadAndCountsThem() {
        IncidentPageParser.Page page = parser.parse(Fixtures.read(Fixtures.INCIDENTS_PAGE));

        // The lost property report has no coordinates, and one row has a single cell
        assertThat(page.skipped()).isEqualTo(2);
        assertThat(page.incidents()).extracting(Incident::sequenceNo).doesNotContain("2026-00016901", "2026-00099999");
    }

    @Test
    void aPageWithNoTableFailsRatherThanReadingAsNoIncidents() {
        assertThatThrownBy(() -> parser.parse(Fixtures.read(Fixtures.INCIDENTS_PAGE_NO_TABLE)))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("No incident table");
    }

    @Test
    void anEmptyTableIsAQuietMomentNotAnError() {
        String html = Fixtures.read(Fixtures.INCIDENTS_PAGE).replaceAll("(?s)<tbody id=\"incident-body\">.*</tbody>",
            "<tbody id=\"incident-body\"></tbody>");

        assertThat(parser.parse(html).incidents()).isEmpty();
    }

    @Test
    void readsTimesInSummerTimeToo() {
        String html = Fixtures.read(Fixtures.INCIDENTS_PAGE).replace("12/20/2026 4:35 pm", "7/4/2026 9:05 AM");

        // Eastern Daylight Time is UTC-4
        assertThat(parser.parse(html).incidents().getFirst().createdAt())
            .isEqualTo(Instant.parse("2026-07-04T13:05:00Z"));
    }

    @Test
    void aLocationWithNoCommaIsAllTown() {
        assertThat(IncidentPageParser.townOf("SEYMOUR AVE, UTICA")).isEqualTo("UTICA");
        assertThat(IncidentPageParser.townOf("A, B, NEW HARTFORD")).isEqualTo("NEW HARTFORD");
        assertThat(IncidentPageParser.townOf("MARCY")).isEqualTo("MARCY");
    }
}
