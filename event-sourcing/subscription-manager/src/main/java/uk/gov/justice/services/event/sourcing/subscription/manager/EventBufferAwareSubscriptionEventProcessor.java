package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.lang.String.format;
import static jakarta.transaction.Transactional.TxType.NOT_SUPPORTED;

import uk.gov.justice.services.event.sourcing.subscription.error.MissingPositionInStreamException;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.messaging.Metadata;

import java.util.Optional;
import java.util.UUID;

import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import org.slf4j.Logger;

/**
 * Runs outside the JMS delivery's transaction, like each event's own processing in {@link SubscriptionEventProcessor}.
 * The buffer lookups therefore never touch the delivery's transaction: if that transaction times out part way through a
 * long drain, the drain carries on to the end instead of failing at its next lookup, and the delivery does not hold a
 * second database connection for the length of the drain. On the class, not the methods, because {@link #process}
 * calls {@link #processConsecutiveEventsFromBuffer} directly, where a method annotation would not be applied.
 */
@Transactional(NOT_SUPPORTED)
public class EventBufferAwareSubscriptionEventProcessor {

    private static final long NO_POSITION_TRIED = 0L;

    @Inject
    private NewEventBufferManager newEventBufferManager;

    @Inject
    private SubscriptionEventProcessor subscriptionEventProcessor;

    @Inject
    private Logger logger;

    public void process(final JsonEnvelope incomingJsonEnvelope, final String componentName) {

        if (subscriptionEventProcessor.processSingleEvent(incomingJsonEnvelope, componentName)) {
            processConsecutiveEventsFromBuffer(incomingJsonEnvelope, componentName);
        }
    }

    /**
     * Processes, in order, the buffered events that follow the position this component has committed for the given
     * event's stream, stopping at the first position that is not in the buffer.
     *
     * Also used when an event is redelivered after it was already processed. If anything failed after that event's
     * processing committed, the redelivery is the only thing that will move the stream on: without this, the events
     * waiting behind it stay in the buffer for good.
     *
     * Each event is looked up from the stream's committed position rather than from the event before it, so a drain
     * that was interrupted part way, or that is running alongside another delivery for the same stream, always carries
     * on from where the stream actually got to. The position looked up must move forward every time: if it does not,
     * the drain stops rather than loop.
     */
    public void processConsecutiveEventsFromBuffer(final JsonEnvelope jsonEnvelope, final String componentName) {

        long lastPositionTried = NO_POSITION_TRIED;
        Optional<JsonEnvelope> nextFromEventBuffer = newEventBufferManager.getNextUnprocessedFromEventBuffer(jsonEnvelope, componentName);
        while (isBeyond(nextFromEventBuffer, lastPositionTried)) {
            final JsonEnvelope nextJsonEnvelopeFromBuffer = nextFromEventBuffer.get();
            subscriptionEventProcessor.processSingleEvent(nextJsonEnvelopeFromBuffer, componentName);
            lastPositionTried = positionOf(nextJsonEnvelopeFromBuffer);
            nextFromEventBuffer = newEventBufferManager.getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer, componentName);
        }

        nextFromEventBuffer.ifPresent(stalledJsonEnvelope -> logStalledDrain(stalledJsonEnvelope, componentName));
    }

    private boolean isBeyond(final Optional<JsonEnvelope> nextFromEventBuffer, final long lastPositionTried) {
        return nextFromEventBuffer
                .map(this::positionOf)
                .filter(nextPosition -> nextPosition > lastPositionTried)
                .isPresent();
    }

    private long positionOf(final JsonEnvelope jsonEnvelope) {
        final Metadata metadata = jsonEnvelope.metadata();
        final Optional<Long> position = metadata.position();
        return position.orElseThrow(() -> new MissingPositionInStreamException(format(
                "No position found in buffered event. name '%s', eventId '%s'",
                metadata.name(),
                metadata.id())));
    }

    private void logStalledDrain(final JsonEnvelope stalledJsonEnvelope, final String componentName) {
        final Metadata metadata = stalledJsonEnvelope.metadata();
        final Optional<UUID> streamId = metadata.streamId();
        final String streamIdText = streamId.map(UUID::toString).orElse("none");
        logger.warn(format(
                "Stopped draining the event buffer: the stream did not move on past position '%s'. streamId '%s', eventId '%s', component '%s'",
                positionOf(stalledJsonEnvelope),
                streamIdText,
                metadata.id(),
                componentName));
    }
}
