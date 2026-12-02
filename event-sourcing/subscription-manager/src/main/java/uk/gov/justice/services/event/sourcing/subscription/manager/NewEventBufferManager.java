package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.lang.String.format;

import uk.gov.justice.services.common.util.UtcClock;
import uk.gov.justice.services.event.buffer.core.repository.streambuffer.EventBufferEvent;
import uk.gov.justice.services.event.buffer.core.repository.streambuffer.NewEventBufferRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.NewStreamStatusRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.StreamStatus;
import uk.gov.justice.services.eventsourcing.source.api.streams.MissingStreamIdException;
import uk.gov.justice.services.eventsourcing.util.messaging.EventSourceNameCalculator;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.messaging.JsonObjectEnvelopeConverter;
import uk.gov.justice.services.messaging.Metadata;

import java.util.Optional;
import java.util.UUID;

import jakarta.inject.Inject;

public class NewEventBufferManager {

    @Inject
    private NewEventBufferRepository newEventBufferRepository;

    @Inject
    private NewStreamStatusRepository newStreamStatusRepository;

    @Inject
    private JsonObjectEnvelopeConverter jsonObjectEnvelopeConverter;

    @Inject
    private BufferedEventFactory bufferedEventFactory;

    @Inject
    private UtcClock clock;

    @Inject
    private EventSourceNameCalculator eventSourceNameCalculator;

    /**
     * Finds, in the event buffer, the event that follows the position this component has committed for the given
     * event's stream. The lookup starts from the committed position in stream_status, not from the given event, so
     * buffered events at or below that position are never picked up and an interrupted drain carries on from where
     * the stream actually got to.
     *
     * Returns nothing while the stream has a recorded stream_error: the event waiting at the next position is the one
     * that failed, and retrying it is left to the stream error being fixed, rather than to whichever unrelated old
     * event happens to be redelivered.
     */
    public Optional<JsonEnvelope> getNextUnprocessedFromEventBuffer(
            final JsonEnvelope jsonEnvelope,
            final String componentName) {

        final Metadata metadata = jsonEnvelope.metadata();
        final UUID streamId = metadata.streamId().orElseThrow(() -> new MissingStreamIdException(
                format("No streamId found in event. name '%s', eventId '%s'",
                        metadata.name(),
                        metadata.id())));
        final String source = eventSourceNameCalculator.getSource(jsonEnvelope);

        final Optional<StreamStatus> streamStatus = newStreamStatusRepository.find(streamId, source, componentName);

        return streamStatus
                .filter(this::hasNoStreamError)
                .flatMap(streamStatusWithoutError -> eventFollowing(streamStatusWithoutError, componentName));
    }

    private boolean hasNoStreamError(final StreamStatus streamStatus) {
        final Optional<UUID> streamErrorId = streamStatus.streamErrorId();
        return streamErrorId.isEmpty();
    }

    private Optional<JsonEnvelope> eventFollowing(final StreamStatus streamStatus, final String componentName) {

        final long nextPosition = streamStatus.position() + 1;

        final Optional<EventBufferEvent> nextEvent = newEventBufferRepository.findByPositionAndStream(
                streamStatus.streamId(),
                nextPosition,
                streamStatus.source(),
                componentName);

        return nextEvent.map(eventBufferEvent -> jsonObjectEnvelopeConverter.asEnvelope(eventBufferEvent.getEvent()));
    }

    public void addToBuffer(final JsonEnvelope incomingJsonEnvelope, final String componentName) {

        final EventBufferEvent eventBufferEvent = bufferedEventFactory.createFrom(
                incomingJsonEnvelope,
                componentName,
                clock.now());

        newEventBufferRepository.insert(eventBufferEvent);
    }
}
