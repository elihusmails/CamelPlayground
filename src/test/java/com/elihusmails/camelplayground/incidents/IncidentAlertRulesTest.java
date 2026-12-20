package com.elihusmails.camelplayground.incidents;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;

import org.junit.jupiter.api.Test;

class IncidentAlertRulesTest {

    private final IncidentAlertRules rules = new IncidentAlertRules("D,E", ".*(STRUCTURE FIRE|SHOOTING).*");

    @Test
    void alertsOnTheMostUrgentPriorityDispatchLevels() {
        assertThat(rules.reasonFor(incident("09E01-CARDIAC ARREST"))).isEqualTo("Priority Dispatch level E");
        assertThat(rules.reasonFor(incident("06D02-BREATHING PROBLEMS"))).isEqualTo("Priority Dispatch level D");
        assertThat(rules.reasonFor(incident("26B01-SICK PERSON"))).isNull();
        assertThat(rules.reasonFor(incident("05A01-BACK PAIN"))).isNull();
    }

    @Test
    void alertsOnSeriousTypesWhateverTheirCase() {
        assertThat(rules.reasonFor(incident("STRUCTURE FIRE"))).isEqualTo("Serious call type");
        assertThat(rules.reasonFor(incident("Shooting - Victim"))).isEqualTo("Serious call type");
        assertThat(rules.reasonFor(incident("NOISE COMPLAINT"))).isNull();
    }

    @Test
    void eachRuleCanBeTurnedOff() {
        IncidentAlertRules none = new IncidentAlertRules("", "");

        assertThat(none.reasonFor(incident("09E01-CARDIAC ARREST"))).isNull();
        assertThat(none.reasonFor(incident("STRUCTURE FIRE"))).isNull();
    }

    @Test
    void readsTheDeterminantLevel() {
        assertThat(IncidentCategory.determinantLevel("32D01-UNKNOWN PROBLEM")).isEqualTo("D");
        assertThat(IncidentCategory.determinantLevel("DOMESTIC")).isNull();
    }

    static Incident incident(String type) {
        Instant created = Instant.parse("2026-12-20T21:35:00Z");
        return new Incident(Incident.idOf("2026-1", created), "2026-1", created, "In Progress", type,
            "Utica Fire Department", "GENESEE ST, UTICA", "UTICA", IncidentCategory.of(type, "Utica Fire Department"),
            43.1, -75.2);
    }
}
