package io.github.duhanguler.dltdeck.core.spi;

import io.github.duhanguler.dltdeck.core.model.DltAlertEvent;

/**
 * Hexagonal outbound alerting port for incident notifications (Slack, PagerDuty, Teams, signed webhooks).
 * Implementations MUST be non-blocking and MUST redact PII before sending data outside the JVM.
 */
public interface DltDeckAlertNotifier {

    DltDeckAlertNotifier NO_OP = event -> {};

    void notify(DltAlertEvent event);
}
