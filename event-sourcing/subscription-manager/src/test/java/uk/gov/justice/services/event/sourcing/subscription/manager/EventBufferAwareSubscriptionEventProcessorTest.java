package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.util.Optional.empty;
import static java.util.Optional.of;
import static java.util.UUID.fromString;
import static jakarta.transaction.Transactional.TxType.NOT_SUPPORTED;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import uk.gov.justice.services.event.sourcing.subscription.error.MissingPositionInStreamException;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.messaging.Metadata;

import java.util.UUID;

import jakarta.transaction.Transactional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;

@ExtendWith(MockitoExtension.class)
public class EventBufferAwareSubscriptionEventProcessorTest {

    private static final String COMPONENT_NAME = "some-component-name";
    private static final UUID EVENT_ID = fromString("e0c3a8f5-6d1b-4c57-9a3e-0f2f3a4b5c6d");

    @Mock
    private NewEventBufferManager newEventBufferManager;

    @Mock
    private SubscriptionEventProcessor subscriptionEventProcessor;

    @Mock
    private Logger logger;

    @InjectMocks
    private EventBufferAwareSubscriptionEventProcessor eventBufferAwareSubscriptionEventProcessor;

    @Test
    public void shouldProcessIncomingEventFirstThenProcessAllEventsFromEventBuffer() throws Exception {

        final JsonEnvelope incomingJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope nextJsonEnvelopeFromBuffer_1 = bufferedEventAt(2L);
        final JsonEnvelope nextJsonEnvelopeFromBuffer_2 = bufferedEventAt(3L);

        when(subscriptionEventProcessor.processSingleEvent(incomingJsonEnvelope, COMPONENT_NAME)).thenReturn(true);
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(incomingJsonEnvelope, COMPONENT_NAME)).thenReturn(of(nextJsonEnvelopeFromBuffer_1));
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer_1, COMPONENT_NAME)).thenReturn(of(nextJsonEnvelopeFromBuffer_2));
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer_2, COMPONENT_NAME)).thenReturn(empty());

        eventBufferAwareSubscriptionEventProcessor.process(incomingJsonEnvelope, COMPONENT_NAME);

        final InOrder inOrder = inOrder(subscriptionEventProcessor, newEventBufferManager);

        inOrder.verify(subscriptionEventProcessor).processSingleEvent(incomingJsonEnvelope, COMPONENT_NAME);
        inOrder.verify(subscriptionEventProcessor).processSingleEvent(nextJsonEnvelopeFromBuffer_1, COMPONENT_NAME);
        inOrder.verify(subscriptionEventProcessor).processSingleEvent(nextJsonEnvelopeFromBuffer_2, COMPONENT_NAME);
        verifyNoInteractions(logger);
    }

    @Test
    public void shouldNotContinueIfIncomingEventNotProcessed() throws Exception {

        final JsonEnvelope incomingJsonEnvelope = mock(JsonEnvelope.class);

        when(subscriptionEventProcessor.processSingleEvent(incomingJsonEnvelope, COMPONENT_NAME)).thenReturn(false);

        eventBufferAwareSubscriptionEventProcessor.process(incomingJsonEnvelope, COMPONENT_NAME);

        verifyNoInteractions(newEventBufferManager);
        verifyNoMoreInteractions(subscriptionEventProcessor);
    }

    @Test
    public void shouldProcessAllConsecutiveEventsFromEventBufferAfterTheStreamPositionWithoutProcessingTheGivenEvent() throws Exception {

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope nextJsonEnvelopeFromBuffer_1 = bufferedEventAt(4L);
        final JsonEnvelope nextJsonEnvelopeFromBuffer_2 = bufferedEventAt(5L);

        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME)).thenReturn(of(nextJsonEnvelopeFromBuffer_1));
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer_1, COMPONENT_NAME)).thenReturn(of(nextJsonEnvelopeFromBuffer_2));
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer_2, COMPONENT_NAME)).thenReturn(empty());

        eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        final InOrder inOrder = inOrder(subscriptionEventProcessor, newEventBufferManager);

        inOrder.verify(newEventBufferManager).getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);
        inOrder.verify(subscriptionEventProcessor).processSingleEvent(nextJsonEnvelopeFromBuffer_1, COMPONENT_NAME);
        inOrder.verify(newEventBufferManager).getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer_1, COMPONENT_NAME);
        inOrder.verify(subscriptionEventProcessor).processSingleEvent(nextJsonEnvelopeFromBuffer_2, COMPONENT_NAME);
        inOrder.verify(newEventBufferManager).getNextUnprocessedFromEventBuffer(nextJsonEnvelopeFromBuffer_2, COMPONENT_NAME);
        verifyNoMoreInteractions(subscriptionEventProcessor);
        verifyNoInteractions(logger);
    }

    @Test
    public void shouldDoNothingIfNoEventInEventBufferFollowsTheStreamPosition() throws Exception {

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);

        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME)).thenReturn(empty());

        eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        verifyNoInteractions(subscriptionEventProcessor);
        verifyNoInteractions(logger);
    }

    @Test
    public void shouldCarryOnFromTheStreamPositionWhenAnotherDeliveryHasAlreadyProcessedTheNextEvent() throws Exception {

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope eventProcessedElsewhere = bufferedEventAt(4L);
        final JsonEnvelope eventAfterOtherDelivery = bufferedEventAt(9L);

        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME)).thenReturn(of(eventProcessedElsewhere));
        when(subscriptionEventProcessor.processSingleEvent(eventProcessedElsewhere, COMPONENT_NAME)).thenReturn(false);
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(eventProcessedElsewhere, COMPONENT_NAME)).thenReturn(of(eventAfterOtherDelivery));
        when(subscriptionEventProcessor.processSingleEvent(eventAfterOtherDelivery, COMPONENT_NAME)).thenReturn(true);
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(eventAfterOtherDelivery, COMPONENT_NAME)).thenReturn(empty());

        eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        final InOrder inOrder = inOrder(subscriptionEventProcessor);
        inOrder.verify(subscriptionEventProcessor).processSingleEvent(eventProcessedElsewhere, COMPONENT_NAME);
        inOrder.verify(subscriptionEventProcessor).processSingleEvent(eventAfterOtherDelivery, COMPONENT_NAME);
        verifyNoInteractions(logger);
    }

    @Test
    public void shouldStopAndLogAWarningIfTheStreamDoesNotMoveOnRatherThanLoopForever() throws Exception {

        final UUID streamId = fromString("4bb2c1bf-21f8-4d0b-9c7e-2b2b1fd5a0f1");
        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope eventThatDoesNotMoveTheStreamOn = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);

        when(eventThatDoesNotMoveTheStreamOn.metadata()).thenReturn(metadata);
        when(metadata.position()).thenReturn(of(4L));
        when(metadata.streamId()).thenReturn(of(streamId));
        when(metadata.id()).thenReturn(EVENT_ID);
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME)).thenReturn(of(eventThatDoesNotMoveTheStreamOn));
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(eventThatDoesNotMoveTheStreamOn, COMPONENT_NAME)).thenReturn(of(eventThatDoesNotMoveTheStreamOn));

        eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        verify(subscriptionEventProcessor, times(1)).processSingleEvent(eventThatDoesNotMoveTheStreamOn, COMPONENT_NAME);
        verify(logger).warn("Stopped draining the event buffer: the stream did not move on past position '4'. " +
                "streamId '4bb2c1bf-21f8-4d0b-9c7e-2b2b1fd5a0f1', eventId 'e0c3a8f5-6d1b-4c57-9a3e-0f2f3a4b5c6d', component 'some-component-name'");
    }

    @Test
    public void shouldLogNoneAsTheStreamIdIfTheEventThatDoesNotMoveTheStreamOnHasNoStreamId() throws Exception {

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope eventThatDoesNotMoveTheStreamOn = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);

        when(eventThatDoesNotMoveTheStreamOn.metadata()).thenReturn(metadata);
        when(metadata.position()).thenReturn(of(4L));
        when(metadata.streamId()).thenReturn(empty());
        when(metadata.id()).thenReturn(EVENT_ID);
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME)).thenReturn(of(eventThatDoesNotMoveTheStreamOn));
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(eventThatDoesNotMoveTheStreamOn, COMPONENT_NAME)).thenReturn(of(eventThatDoesNotMoveTheStreamOn));

        eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(redeliveredJsonEnvelope, COMPONENT_NAME);

        verify(logger).warn("Stopped draining the event buffer: the stream did not move on past position '4'. " +
                "streamId 'none', eventId 'e0c3a8f5-6d1b-4c57-9a3e-0f2f3a4b5c6d', component 'some-component-name'");
    }

    @Test
    public void shouldThrowMissingPositionInStreamExceptionIfABufferedEventHasNoPosition() throws Exception {

        final JsonEnvelope redeliveredJsonEnvelope = mock(JsonEnvelope.class);
        final JsonEnvelope bufferedEventWithoutPosition = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);

        when(bufferedEventWithoutPosition.metadata()).thenReturn(metadata);
        when(metadata.position()).thenReturn(empty());
        when(metadata.name()).thenReturn("some-event-name");
        when(metadata.id()).thenReturn(EVENT_ID);
        when(newEventBufferManager.getNextUnprocessedFromEventBuffer(redeliveredJsonEnvelope, COMPONENT_NAME)).thenReturn(of(bufferedEventWithoutPosition));

        final MissingPositionInStreamException missingPositionInStreamException = assertThrows(
                MissingPositionInStreamException.class,
                () -> eventBufferAwareSubscriptionEventProcessor.processConsecutiveEventsFromBuffer(redeliveredJsonEnvelope, COMPONENT_NAME));

        assertThat(missingPositionInStreamException.getMessage(), is("No position found in buffered event. name 'some-event-name', eventId 'e0c3a8f5-6d1b-4c57-9a3e-0f2f3a4b5c6d'"));
        verifyNoInteractions(subscriptionEventProcessor);
    }

    @Test
    public void shouldRunOutsideTheJmsDeliveryTransactionSoATimedOutDeliveryDoesNotStopTheDrain() throws Exception {

        final Transactional transactional = EventBufferAwareSubscriptionEventProcessor.class.getAnnotation(Transactional.class);

        assertThat(transactional.value(), is(NOT_SUPPORTED));
    }

    private JsonEnvelope bufferedEventAt(final long position) {
        final JsonEnvelope jsonEnvelope = mock(JsonEnvelope.class);
        final Metadata metadata = mock(Metadata.class);
        when(jsonEnvelope.metadata()).thenReturn(metadata);
        when(metadata.position()).thenReturn(of(position));
        return jsonEnvelope;
    }
}
