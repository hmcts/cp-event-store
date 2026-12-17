package uk.gov.justice.services.event.sourcing.subscription.manager;

import java.util.UUID;

import javax.persistence.Column;
import javax.persistence.Entity;
import javax.persistence.Id;
import javax.persistence.Table;

/**
 * A viewstore row written by two kinds of event, like sjp's defendant: one event sets the interpreter language, the
 * other the hearing language. No {@code @Version} and no {@code @DynamicUpdate}, as in the contexts, so Hibernate
 * writes every column whenever it flushes a change.
 */
@Entity
@Table(name = "stale_check_defendant")
public class StaleCheckDefendant {

    @Id
    @Column(name = "id")
    private UUID id;

    @Column(name = "interpreter_language")
    private String interpreterLanguage;

    @Column(name = "speak_welsh")
    private boolean speakWelsh;

    protected StaleCheckDefendant() {
    }

    public UUID getId() {
        return id;
    }

    public String getInterpreterLanguage() {
        return interpreterLanguage;
    }

    public void setInterpreterLanguage(final String interpreterLanguage) {
        this.interpreterLanguage = interpreterLanguage;
    }

    public boolean isSpeakWelsh() {
        return speakWelsh;
    }

    public void setSpeakWelsh(final boolean speakWelsh) {
        this.speakWelsh = speakWelsh;
    }
}
