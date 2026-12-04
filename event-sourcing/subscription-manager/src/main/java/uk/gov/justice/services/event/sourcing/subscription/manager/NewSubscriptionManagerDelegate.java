package uk.gov.justice.services.event.sourcing.subscription.manager;

import uk.gov.justice.services.eventsourcing.util.messaging.EventSourceNameCalculator;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.metrics.micrometer.counters.MicrometerMetricsCounters;

import jakarta.inject.Inject;

@SuppressWarnings("java:S1192")
public class NewSubscriptionManagerDelegate {

    @Inject
    private EventBufferAwareSubscriptionEventProcessor eventBufferAwareSubscriptionEventProcessor;

    @Inject
    private StreamStatusService streamStatusService;

    @Inject
    private MicrometerMetricsCounters micrometerMetricsCounters;

    @Inject
    private EventSourceNameCalculator eventSourceNameCalculator;

    public void process(final JsonEnvelope incomingJsonEnvelope, final String componentName) {

        final String source = eventSourceNameCalculator.getSource(incomingJsonEnvelope);
        micrometerMetricsCounters.incrementEventsReceivedCount(source, componentName);

        final EventOrderingStatus eventOrderingStatus = streamStatusService.handleStreamStatusUpdates(
                incomingJsonEnvelope,
                componentName);

        switch (eventOrderingStatus) {
            case EVENT_CORRECTLY_ORDERED -> eventBufferAwareSubscriptionEventProcessor.process(incomingJsonEnvelope, componentName);
            case EVENT_ALREADY_PROCESSED -> eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(incomingJsonEnvelope, componentName);
            case EVENT_OUT_OF_ORDER -> {
                // already added to the event buffer by the StreamStatusService; processed once the gap before it is filled
            }
        }
    }
}
