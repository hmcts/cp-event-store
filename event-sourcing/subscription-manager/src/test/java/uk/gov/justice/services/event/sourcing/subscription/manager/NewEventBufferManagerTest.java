package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.util.Optional.empty;
import static java.util.Optional.of;
import static java.util.UUID.fromString;
import static java.util.UUID.randomUUID;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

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

import java.time.ZonedDateTime;
import java.util.Optional;
import java.util.UUID;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

@ExtendWith(MockitoExtension.class)
public class NewEventBufferManagerTest {

    private static final String SOURCE = "some-source";
    private static final String COMPONENT_NAME = "some-component";

    @Mock
    private NewEventBufferRepository newEventBufferRepository;

    @Mock
    private NewStreamStatusRepository newStreamStatusRepository;

    @Mock
    private JsonObjectEnvelopeConverter jsonObjectEnvelopeConverter;

    @Mock
    private BufferedEventFactory bufferedEventFactory;

    @Mock
    private UtcClock clock;

    @Mock
    private EventSourceNameCalculator eventSourceNameCalculator;

    @InjectMocks
    private NewEventBufferManager newEventBufferManager;

    @Test
    public void shouldGetTheEventThatFollowsTheCommittedStreamPositionFromTheEventBufferAndConvertToJsonEnvelope() throws Exception {

        final UUID streamId = randomUUID();
        final String jsonEnvelopeJson = "some-envelope-json";

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope nextJsonEnvelope = mock(JsonEnvelope.class);
        final EventBufferEvent eventBufferEvent = mock(EventBufferEvent.class);
        final Metadata metadata = mock(Metadata.class);
        final StreamStatus streamStatus = streamStatusAt(streamId, 23L);

        when(redeliveredJsonEnvelope.metadata()).thenReturn(metadata);
        when(metadata.streamId()).thenReturn(of(streamId));
        when(eventSourceNameCalculator.getSource(redeliveredJsonEnvelope)).thenReturn(SOURCE);
        when(newStreamStatusRepository.find(streamId, SOURCE, COMPONENT_NAME)).thenReturn(of(streamStatus));
        when(newEventBufferRepository.findByPositionAndStream(streamId, 24L, SOURCE, COMPONENT_NAME)).thenReturn(of(eventBufferEvent));
        when(eventBufferEvent.getEvent()).thenReturn(jsonEnvelopeJson);
        when(jsonObjectEnvelopeConverter.asEnvelope(jsonEnvelopeJson)).thenReturn(nextJsonEnvelope);

        final Optional<JsonEnvelope> nextFromEventBuffer = newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        assertThat(nextFromEventBuffer, is(of(nextJsonEnvelope)));
        verify(metadata, never()).position();
    }

    @Test
    public void shouldReturnEmptyIfTheEventThatFollowsTheCommittedStreamPositionIsNotInTheEventBuffer() throws Exception {

        final UUID streamId = randomUUID();

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);
        final StreamStatus streamStatus = streamStatusAt(streamId, 7263L);

        when(redeliveredJsonEnvelope.metadata()).thenReturn(metadata);
        when(metadata.streamId()).thenReturn(of(streamId));
        when(eventSourceNameCalculator.getSource(redeliveredJsonEnvelope)).thenReturn(SOURCE);
        when(newStreamStatusRepository.find(streamId, SOURCE, COMPONENT_NAME)).thenReturn(of(streamStatus));
        when(newEventBufferRepository.findByPositionAndStream(streamId, 7264L, SOURCE, COMPONENT_NAME)).thenReturn(empty());

        final Optional<JsonEnvelope> nextFromEventBuffer = newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        assertThat(nextFromEventBuffer, is(empty()));
    }

    @Test
    public void shouldReturnEmptyWithoutLookingInTheEventBufferIfTheStreamHasNoStreamStatus() throws Exception {

        final UUID streamId = randomUUID();

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);

        when(redeliveredJsonEnvelope.metadata()).thenReturn(metadata);
        when(metadata.streamId()).thenReturn(of(streamId));
        when(eventSourceNameCalculator.getSource(redeliveredJsonEnvelope)).thenReturn(SOURCE);
        when(newStreamStatusRepository.find(streamId, SOURCE, COMPONENT_NAME)).thenReturn(empty());

        final Optional<JsonEnvelope> nextFromEventBuffer = newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        assertThat(nextFromEventBuffer, is(empty()));
        verifyNoInteractions(newEventBufferRepository);
    }

    @Test
    public void shouldReturnEmptyWithoutLookingInTheEventBufferIfTheStreamHasARecordedStreamError() throws Exception {

        final UUID streamId = randomUUID();
        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);
        final StreamStatus streamStatusWithError = new StreamStatus(streamId, 23L, SOURCE, COMPONENT_NAME, of(randomUUID()), of(24L), new UtcClock().now(), 30L, false);

        when(redeliveredJsonEnvelope.metadata()).thenReturn(metadata);
        when(metadata.streamId()).thenReturn(of(streamId));
        when(eventSourceNameCalculator.getSource(redeliveredJsonEnvelope)).thenReturn(SOURCE);
        when(newStreamStatusRepository.find(streamId, SOURCE, COMPONENT_NAME)).thenReturn(of(streamStatusWithError));

        final Optional<JsonEnvelope> nextFromEventBuffer = newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        assertThat(nextFromEventBuffer, is(empty()));
        verifyNoInteractions(newEventBufferRepository);
    }

    @Test
    public void shouldThrowMissingStreamIdExceptionIfNoStreamIdFoundInEventWhenGettingNextFromEventBuffer() throws Exception {

        final String eventName = "some-event-name";
        final UUID eventId = fromString("b9d3f7a4-f6ee-4447-95bd-cf804fd2afc4");

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);

        when(redeliveredJsonEnvelope.metadata()).thenReturn(metadata);
        when(metadata.name()).thenReturn(eventName);
        when(metadata.streamId()).thenReturn(empty());
        when(metadata.id()).thenReturn(eventId);

        final MissingStreamIdException missingStreamIdException = assertThrows(
                MissingStreamIdException.class,
                () -> newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME));

        assertThat(missingStreamIdException.getMessage(), is("No streamId found in event. name 'some-event-name', eventId 'b9d3f7a4-f6ee-4447-95bd-cf804fd2afc4'"));
        verifyNoInteractions(newStreamStatusRepository);
        verifyNoInteractions(newEventBufferRepository);
    }

    @Test
    public void shouldBufferAnEventInTheEventBufferTable() throws Exception {

        final ZonedDateTime bufferedAt = new UtcClock().now();

        final JsonEnvelope incomingJsonEnvelope = mock(JsonEnvelope.class);
        final EventBufferEvent eventBufferEvent = mock(EventBufferEvent.class);

        when(clock.now()).thenReturn(bufferedAt);

        when(bufferedEventFactory.createFrom(
                incomingJsonEnvelope,
                COMPONENT_NAME,
                bufferedAt)).thenReturn(eventBufferEvent);

        newEventBufferManager.addToBuffer(incomingJsonEnvelope, COMPONENT_NAME);

        verify(newEventBufferRepository).insert(eventBufferEvent);
    }

    private StreamStatus streamStatusAt(final UUID streamId, final long position) {
        return new StreamStatus(streamId, position, SOURCE, COMPONENT_NAME, empty(), empty(), new UtcClock().now(), position, true);
    }
}
