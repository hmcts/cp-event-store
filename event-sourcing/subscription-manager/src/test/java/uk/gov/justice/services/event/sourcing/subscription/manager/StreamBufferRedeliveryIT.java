package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.util.UUID.randomUUID;
import static java.util.stream.Collectors.toList;
import static java.util.stream.LongStream.rangeClosed;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static uk.gov.justice.services.messaging.JsonEnvelope.envelopeFrom;
import static uk.gov.justice.services.messaging.JsonEnvelope.metadataBuilder;
import static uk.gov.justice.services.messaging.JsonObjects.getJsonBuilderFactory;
import static uk.gov.justice.services.test.utils.core.reflection.ReflectionUtil.setField;

import uk.gov.justice.services.common.converter.jackson.ObjectMapperProducer;
import uk.gov.justice.services.common.util.UtcClock;
import uk.gov.justice.services.core.interceptor.InterceptorChainProcessor;
import uk.gov.justice.services.core.interceptor.InterceptorChainProcessorProducer;
import uk.gov.justice.services.core.interceptor.InterceptorContext;
import uk.gov.justice.services.event.buffer.core.repository.streambuffer.EventBufferEvent;
import uk.gov.justice.services.event.buffer.core.repository.streambuffer.NewEventBufferRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.NewStreamStatusRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.NewStreamStatusRowMapper;
import uk.gov.justice.services.event.buffer.core.repository.subscription.StreamStatus;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorRepository;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorStatusHandler;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamProcessingException;
import uk.gov.justice.services.event.sourcing.subscription.manager.cdi.InterceptorContextProvider;
import uk.gov.justice.services.eventsourcing.util.messaging.EventSourceNameCalculator;
import uk.gov.justice.services.jdbc.persistence.ViewStoreJdbcDataSourceProvider;
import uk.gov.justice.services.messaging.DefaultJsonObjectEnvelopeConverter;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.metrics.micrometer.counters.MicrometerMetricsCounters;
import uk.gov.justice.services.test.utils.persistence.DatabaseCleaner;
import uk.gov.justice.services.test.utils.persistence.TestJdbcDataSourceProvider;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import javax.sql.DataSource;
import javax.transaction.UserTransaction;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;

/**
 * Runs the event listener's stream processing against a real stream_status and stream_buffer, with only the event
 * handler, transactions and error recording replaced. Each JMS delivery is a call to
 * {@link NewSubscriptionManagerDelegate#process(JsonEnvelope, String)}; a redelivery is the same envelope again.
 */
@ExtendWith(MockitoExtension.class)
public class StreamBufferRedeliveryIT {

    private static final String FRAMEWORK = "framework";
    private static final String EVENT_NAME = "sjp.events.case-status-changed";
    private static final String SOURCE = "sjp";
    private static final String COMPONENT = "EVENT_LISTENER";

    @Mock
    private ViewStoreJdbcDataSourceProvider viewStoreJdbcDataSourceProvider;

    @Mock
    private InterceptorChainProcessorProducer interceptorChainProcessorProducer;

    @Mock
    private InterceptorChainProcessor interceptorChainProcessor;

    @Mock
    private StreamErrorStatusHandler streamErrorStatusHandler;

    @Mock
    private StreamErrorRepository streamErrorRepository;

    @Mock
    private UserTransaction userTransaction;

    @Mock
    private MicrometerMetricsCounters micrometerMetricsCounters;

    @Mock
    private Logger logger;

    private NewStreamStatusRepository newStreamStatusRepository;
    private NewEventBufferRepository newEventBufferRepository;
    private BufferedEventFactory bufferedEventFactory;
    private NewSubscriptionManagerDelegate newSubscriptionManagerDelegate;

    private final List<Long> handledPositions = new ArrayList<>();
    private final AtomicInteger handlerFailuresRemaining = new AtomicInteger(0);
    private long failingPosition;

    @BeforeEach
    public void cleanDatabaseAndWireStreamProcessing() {
        new DatabaseCleaner().cleanViewStoreTables(FRAMEWORK, "stream_status", "stream_buffer", "stream_error");

        final DataSource viewStoreDataSource = new TestJdbcDataSourceProvider().getViewStoreDataSource(FRAMEWORK);
        when(viewStoreJdbcDataSourceProvider.getDataSource()).thenReturn(viewStoreDataSource);
        when(interceptorChainProcessorProducer.produceLocalProcessor(COMPONENT)).thenReturn(interceptorChainProcessor);
        doAnswer(invocation -> handle(invocation.getArgument(0)))
                .when(interceptorChainProcessor).process(any(InterceptorContext.class));

        final UtcClock clock = new UtcClock();
        final EventSourceNameCalculator eventSourceNameCalculator = new EventSourceNameCalculator();
        final EventProcessingStatusCalculator eventProcessingStatusCalculator = new EventProcessingStatusCalculator();

        final DefaultJsonObjectEnvelopeConverter jsonObjectEnvelopeConverter = new DefaultJsonObjectEnvelopeConverter();
        setField(jsonObjectEnvelopeConverter, "objectMapper", new ObjectMapperProducer().objectMapper());

        final TransactionHandler transactionHandler = new TransactionHandler();
        setField(transactionHandler, "logger", logger);

        newStreamStatusRepository = new NewStreamStatusRepository();
        setField(newStreamStatusRepository, "streamStatusRowMapper", new NewStreamStatusRowMapper());
        setField(newStreamStatusRepository, "viewStoreJdbcDataSourceProvider", viewStoreJdbcDataSourceProvider);

        newEventBufferRepository = new NewEventBufferRepository();
        setField(newEventBufferRepository, "viewStoreJdbcDataSourceProvider", viewStoreJdbcDataSourceProvider);

        bufferedEventFactory = new BufferedEventFactory();
        setField(bufferedEventFactory, "jsonObjectEnvelopeConverter", jsonObjectEnvelopeConverter);
        setField(bufferedEventFactory, "eventSourceNameCalculator", eventSourceNameCalculator);

        final NewEventBufferManager newEventBufferManager = new NewEventBufferManager();
        setField(newEventBufferManager, "newEventBufferRepository", newEventBufferRepository);
        setField(newEventBufferManager, "newStreamStatusRepository", newStreamStatusRepository);
        setField(newEventBufferManager, "jsonObjectEnvelopeConverter", jsonObjectEnvelopeConverter);
        setField(newEventBufferManager, "bufferedEventFactory", bufferedEventFactory);
        setField(newEventBufferManager, "clock", clock);
        setField(newEventBufferManager, "eventSourceNameCalculator", eventSourceNameCalculator);

        final LatestKnownPositionAndIsUpToDateUpdater latestKnownPositionAndIsUpToDateUpdater = new LatestKnownPositionAndIsUpToDateUpdater();
        setField(latestKnownPositionAndIsUpToDateUpdater, "newStreamStatusRepository", newStreamStatusRepository);

        final StreamStatusService streamStatusService = new StreamStatusService();
        setField(streamStatusService, "newStreamStatusRepository", newStreamStatusRepository);
        setField(streamStatusService, "eventProcessingStatusCalculator", eventProcessingStatusCalculator);
        setField(streamStatusService, "newEventBufferManager", newEventBufferManager);
        setField(streamStatusService, "latestKnownPositionAndIsUpToDateUpdater", latestKnownPositionAndIsUpToDateUpdater);
        setField(streamStatusService, "userTransaction", userTransaction);
        setField(streamStatusService, "transactionHandler", transactionHandler);
        setField(streamStatusService, "micrometerMetricsCounters", micrometerMetricsCounters);
        setField(streamStatusService, "clock", clock);
        setField(streamStatusService, "logger", logger);
        setField(streamStatusService, "eventSourceNameCalculator", eventSourceNameCalculator);

        final SubscriptionEventProcessor subscriptionEventProcessor = new SubscriptionEventProcessor();
        setField(subscriptionEventProcessor, "interceptorContextProvider", new InterceptorContextProvider());
        setField(subscriptionEventProcessor, "streamErrorStatusHandler", streamErrorStatusHandler);
        setField(subscriptionEventProcessor, "interceptorChainProcessorProducer", interceptorChainProcessorProducer);
        setField(subscriptionEventProcessor, "newStreamStatusRepository", newStreamStatusRepository);
        setField(subscriptionEventProcessor, "newEventBufferRepository", newEventBufferRepository);
        setField(subscriptionEventProcessor, "streamErrorRepository", streamErrorRepository);
        setField(subscriptionEventProcessor, "eventProcessingStatusCalculator", eventProcessingStatusCalculator);
        setField(subscriptionEventProcessor, "userTransaction", userTransaction);
        setField(subscriptionEventProcessor, "transactionHandler", transactionHandler);
        setField(subscriptionEventProcessor, "micrometerMetricsCounters", micrometerMetricsCounters);
        setField(subscriptionEventProcessor, "eventSourceNameCalculator", eventSourceNameCalculator);

        final EventBufferAwareSubscriptionEventProcessor eventBufferAwareSubscriptionEventProcessor = new EventBufferAwareSubscriptionEventProcessor();
        setField(eventBufferAwareSubscriptionEventProcessor, "newEventBufferManager", newEventBufferManager);
        setField(eventBufferAwareSubscriptionEventProcessor, "subscriptionEventProcessor", subscriptionEventProcessor);
        setField(eventBufferAwareSubscriptionEventProcessor, "logger", logger);

        newSubscriptionManagerDelegate = new NewSubscriptionManagerDelegate();
        setField(newSubscriptionManagerDelegate, "eventBufferAwareSubscriptionEventProcessor", eventBufferAwareSubscriptionEventProcessor);
        setField(newSubscriptionManagerDelegate, "streamStatusService", streamStatusService);
        setField(newSubscriptionManagerDelegate, "micrometerMetricsCounters", micrometerMetricsCounters);
        setField(newSubscriptionManagerDelegate, "eventSourceNameCalculator", eventSourceNameCalculator);
    }

    @Test
    public void shouldProcessBufferedEventWhenEventIsRedeliveredAfterProcessingTheBufferedEventFailed() {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);
        final JsonEnvelope secondEvent = eventAt(streamId, 2L);

        newSubscriptionManagerDelegate.process(secondEvent, COMPONENT);

        failHandlerOnceAt(2L);
        assertThrows(StreamProcessingException.class, () -> newSubscriptionManagerDelegate.process(firstEvent, COMPONENT));

        assertThat(streamPosition(streamId), is(1L));
        assertThat(bufferedEventAt(streamId, 2L).isPresent(), is(true));

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions, contains(1L, 2L));
        assertThat(streamPosition(streamId), is(2L));
        assertThat(bufferedEventAt(streamId, 2L).isPresent(), is(false));
    }

    @Test
    public void shouldProcessAllConsecutiveBufferedEventsWhenEventIsRedeliveredAfterProcessingTheBufferedEventFailed() {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);
        final JsonEnvelope secondEvent = eventAt(streamId, 2L);
        final JsonEnvelope thirdEvent = eventAt(streamId, 3L);

        newSubscriptionManagerDelegate.process(secondEvent, COMPONENT);
        newSubscriptionManagerDelegate.process(thirdEvent, COMPONENT);

        failHandlerOnceAt(2L);
        assertThrows(StreamProcessingException.class, () -> newSubscriptionManagerDelegate.process(firstEvent, COMPONENT));

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions, contains(1L, 2L, 3L));
        assertThat(streamPosition(streamId), is(3L));
        assertThat(bufferedEventAt(streamId, 2L).isPresent(), is(false));
        assertThat(bufferedEventAt(streamId, 3L).isPresent(), is(false));
    }

    @Test
    public void shouldIgnoreRedeliveryOfAnOlderEventWithoutProcessingAnythingAgain() {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);
        final JsonEnvelope secondEvent = eventAt(streamId, 2L);

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);
        newSubscriptionManagerDelegate.process(secondEvent, COMPONENT);

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions, contains(1L, 2L));
        assertThat(streamPosition(streamId), is(2L));
    }

    @Test
    public void shouldCarryOnFromWhereTheStreamGotToWhenEventIsRedeliveredAfterTheBufferDrainFailedPartWay() {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);

        newSubscriptionManagerDelegate.process(eventAt(streamId, 2L), COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 3L), COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 4L), COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 5L), COMPONENT);

        failHandlerOnceAt(4L);
        assertThrows(StreamProcessingException.class, () -> newSubscriptionManagerDelegate.process(firstEvent, COMPONENT));

        assertThat(handledPositions, contains(1L, 2L, 3L));
        assertThat(streamPosition(streamId), is(3L));

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions, contains(1L, 2L, 3L, 4L, 5L));
        assertThat(streamPosition(streamId), is(5L));
        assertThat(bufferedEventAt(streamId, 4L).isPresent(), is(false));
        assertThat(bufferedEventAt(streamId, 5L).isPresent(), is(false));
        verify(logger, never()).warn(anyString());
    }

    @Test
    public void shouldIgnoreStaleBufferedEventsAtOrBelowTheStreamPositionAndProcessTheEventsThatFollowTheStreamPosition() {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 2L), COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 3L), COMPONENT);
        insertIntoStreamBufferDirectly(eventAt(streamId, 2L));
        insertIntoStreamBufferDirectly(eventAt(streamId, 4L));
        insertIntoStreamBufferDirectly(eventAt(streamId, 5L));
        handledPositions.clear();

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions, contains(4L, 5L));
        assertThat(streamPosition(streamId), is(5L));
        assertThat(bufferedEventAt(streamId, 4L).isPresent(), is(false));
        assertThat(bufferedEventAt(streamId, 5L).isPresent(), is(false));
        verify(logger, never()).warn(anyString());
    }

    @Test
    public void shouldLeaveBufferedEventsWaitingBehindAMissingEventUntouchedWhenAnEventIsRedelivered() {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 3L), COMPONENT);
        newSubscriptionManagerDelegate.process(eventAt(streamId, 4L), COMPONENT);

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions, contains(1L));
        assertThat(streamPosition(streamId), is(1L));
        assertThat(bufferedEventAt(streamId, 3L).isPresent(), is(true));
        assertThat(bufferedEventAt(streamId, 4L).isPresent(), is(true));
    }

    @Test
    public void shouldProcessALongRunOfBufferedEventsInOrderWhenTheMissingEventArrives() {

        final UUID streamId = randomUUID();
        final long lastPosition = 500L;

        rangeClosed(2L, lastPosition)
                .mapToObj(position -> eventAt(streamId, position))
                .forEach(bufferedEvent -> newSubscriptionManagerDelegate.process(bufferedEvent, COMPONENT));

        assertThat(handledPositions, is(empty()));

        newSubscriptionManagerDelegate.process(eventAt(streamId, 1L), COMPONENT);

        final List<Long> allPositions = rangeClosed(1L, lastPosition).boxed().collect(toList());
        assertThat(handledPositions, is(allPositions));
        assertThat(streamPosition(streamId), is(lastPosition));
        assertThat(bufferedEventAt(streamId, lastPosition).isPresent(), is(false));
    }

    private Optional<JsonEnvelope> handle(final InterceptorContext interceptorContext) {
        final JsonEnvelope inputEnvelope = interceptorContext.inputEnvelope();
        final long position = inputEnvelope.metadata().position().orElseThrow();

        if (position == failingPosition && handlerFailuresRemaining.getAndDecrement() > 0) {
            throw new IllegalStateException("IJ031084: Unable to create connection");
        }

        handledPositions.add(position);
        return Optional.empty();
    }

    private void failHandlerOnceAt(final long position) {
        failingPosition = position;
        handlerFailuresRemaining.set(1);
    }

    private long streamPosition(final UUID streamId) {
        final Optional<StreamStatus> streamStatus = newStreamStatusRepository.find(streamId, SOURCE, COMPONENT);
        final StreamStatus foundStreamStatus = streamStatus.orElseThrow();
        return foundStreamStatus.position();
    }

    private void insertIntoStreamBufferDirectly(final JsonEnvelope jsonEnvelope) {
        final EventBufferEvent eventBufferEvent = bufferedEventFactory.createFrom(jsonEnvelope, COMPONENT, new UtcClock().now());
        newEventBufferRepository.insert(eventBufferEvent);
    }

    private Optional<EventBufferEvent> bufferedEventAt(final UUID streamId, final long position) {
        return newEventBufferRepository.findByPositionAndStream(streamId, position, SOURCE, COMPONENT);
    }

    private JsonEnvelope eventAt(final UUID streamId, final long position) {
        return envelopeFrom(
                metadataBuilder()
                        .withId(randomUUID())
                        .withName(EVENT_NAME)
                        .withStreamId(streamId)
                        .withPosition(position)
                        .withSource(SOURCE),
                getJsonBuilderFactory().createObjectBuilder().build());
    }
}
