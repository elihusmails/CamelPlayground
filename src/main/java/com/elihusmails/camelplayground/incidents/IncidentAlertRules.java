package com.elihusmails.camelplayground.incidents;

import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

/**
 * Decides which incidents raise an alert (see IncidentAlertRoute). Two rules, both
 * set in application.yml under incident-alerts:
 * <ul>
 *   <li>{@code determinants}: Priority Dispatch levels that alert, D and E by
 *       default. A medical or fire call's code carries its level, from A (least
 *       urgent) to E (immediately life-threatening): "09E01-CARDIAC ARREST" is E.</li>
 *   <li>{@code types}: a regular expression for the other types that alert, such
 *       as a structure fire or a shooting. Matched against the whole type, case ignored.</li>
 * </ul>
 */
@Component("incidentAlertRules")
public class IncidentAlertRules {

    private final Set<String> determinants;
    private final Pattern types;

    public IncidentAlertRules(@Value("${incident-alerts.determinants:D,E}") String determinants,
                              @Value("${incident-alerts.types:}") String types) {
        this.determinants = Arrays.stream(determinants.split(","))
            .map(s -> s.strip().toUpperCase(Locale.ROOT)).filter(s -> !s.isEmpty()).collect(Collectors.toSet());
        this.types = types.isBlank() ? null : Pattern.compile(types, Pattern.CASE_INSENSITIVE);
    }

    /** Why this incident raises an alert, or null if it doesn't. */
    public String reasonFor(Incident incident) {
        String level = IncidentCategory.determinantLevel(incident.type());
        if (level != null && determinants.contains(level)) {
            return "Priority Dispatch level " + level;
        }
        if (types != null && types.matcher(incident.type()).matches()) {
            return "Serious call type";
        }
        return null;
    }
}
