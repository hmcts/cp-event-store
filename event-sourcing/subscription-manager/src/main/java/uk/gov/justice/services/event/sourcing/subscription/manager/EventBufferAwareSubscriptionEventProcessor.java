package uk.gov.justice.services.event.sourcing.subscription.manager;

import uk.gov.justice.services.messaging.JsonEnvelope;

import java.util.Optional;

import jakarta.inject.Inject;

public class EventBufferAwareSubscriptionEventProcessor {

    @Inject
    private NewEventBufferManager newEventBufferManager;

    @Inject
    private SubscriptionEventProcessor subscriptionEventProcessor;

    public void process(final JsonEnvelope incomingJsonEnvelope, final String componentName) {

        if (subscriptionEventProcessor.processSingleEvent(incomingJsonEnvelope, componentName)) {
            processConsecutiveEventsFromBuffer(incomingJsonEnvelope, componentName);
        }
    }

    /**
     * Processes, in order, the buffered events that follow the given event, stopping at the first position that is
     * not in the buffer.
     *
     * Also used when an event is redelivered after it was already processed. If anything failed after that event's
     * processing committed, the redelivery is the only thing that will move the stream on: without this, the events
     * waiting behind it stay in the buffer for good.
     */
    public void processConsecutiveEventsFromBuffer(final JsonEnvelope processedJsonEnvelope, final String componentName) {

        Optional<JsonEnvelope> nextFromEventBuffer = newEventBufferManager.getNextFromEventBuffer(processedJsonEnvelope, componentName);
        while (nextFromEventBuffer.isPresent()) {
            final JsonEnvelope nextJsonEnvelopeFromBuffer = nextFromEventBuffer.get();
            subscriptionEventProcessor.processSingleEvent(nextJsonEnvelopeFromBuffer, componentName);
            nextFromEventBuffer = newEventBufferManager.getNextFromEventBuffer(nextJsonEnvelopeFromBuffer, componentName);
        }
    }
}
