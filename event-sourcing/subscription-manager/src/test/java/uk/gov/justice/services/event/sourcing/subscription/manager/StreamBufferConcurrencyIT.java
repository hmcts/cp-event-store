package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.util.UUID.randomUUID;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.Collectors.toList;
import static java.util.stream.LongStream.rangeClosed;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.when;
import static uk.gov.justice.services.messaging.JsonEnvelope.envelopeFrom;
import static uk.gov.justice.services.messaging.JsonEnvelope.metadataBuilder;
import static uk.gov.justice.services.messaging.JsonObjects.getJsonBuilderFactory;

import uk.gov.justice.services.core.interceptor.InterceptorChainProcessor;
import uk.gov.justice.services.core.interceptor.InterceptorChainProcessorProducer;
import uk.gov.justice.services.core.interceptor.InterceptorContext;
import uk.gov.justice.services.event.buffer.core.repository.streambuffer.NewEventBufferRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.NewStreamStatusRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.StreamStatus;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorRepository;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorStatusHandler;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamProcessingException;
import uk.gov.justice.services.jdbc.persistence.ViewStoreJdbcDataSourceProvider;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.metrics.micrometer.counters.MicrometerMetricsCounters;
import uk.gov.justice.services.test.utils.persistence.DatabaseCleaner;
import uk.gov.justice.services.test.utils.persistence.TestJdbcDataSourceProvider;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import javax.sql.DataSource;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;

/**
 * Runs the stream processing on many threads at once with real transactions: each thread's transaction holds one
 * database connection, so the stream_status row lock is held until commit and a failure really rolls back
 * (see {@link ThreadBoundConnectionTransaction}). Each JMS delivery is a call to
 * {@link NewSubscriptionManagerDelegate#process(JsonEnvelope, String)}; a redelivery is the same envelope again.
 */
@ExtendWith(MockitoExtension.class)
public class StreamBufferConcurrencyIT {

    private static final String FRAMEWORK = "framework";
    private static final String EVENT_NAME = "sjp.events.case-status-changed";
    private static final String SOURCE = "sjp";
    private static final String COMPONENT = "EVENT_LISTENER";
    private static final int NUMBER_OF_THREADS = 12;
    private static final long TIMEOUT_SECONDS = 120L;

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
    private MicrometerMetricsCounters micrometerMetricsCounters;

    @Mock
    private Logger logger;

    private DataSource viewStoreDataSource;
    private NewStreamStatusRepository newStreamStatusRepository;
    private NewEventBufferRepository newEventBufferRepository;
    private NewSubscriptionManagerDelegate newSubscriptionManagerDelegate;

    private final Map<UUID, List<Long>> handledPositionsByStream = new ConcurrentHashMap<>();
    private final List<Long> failOncePositions = new CopyOnWriteArrayList<>();
    private volatile long handlerDelayMillis;
    private volatile CountDownLatch handledEventsLatch = new CountDownLatch(0);

    @BeforeEach
    public void cleanDatabaseAndWireStreamProcessingWithRealTransactions() {
        new DatabaseCleaner().cleanViewStoreTables(FRAMEWORK, "stream_status", "stream_buffer", "stream_error", "stream_error_hash");

        viewStoreDataSource = new TestJdbcDataSourceProvider().getViewStoreDataSource(FRAMEWORK);
        final ThreadBoundConnectionTransaction threadBoundConnectionTransaction = new ThreadBoundConnectionTransaction(viewStoreDataSource);
        when(viewStoreJdbcDataSourceProvider.getDataSource()).thenReturn(threadBoundConnectionTransaction.transactionAwareDataSource());
        when(interceptorChainProcessorProducer.produceLocalProcessor(COMPONENT)).thenReturn(interceptorChainProcessor);
        doAnswer(invocation -> handle(invocation.getArgument(0)))
                .when(interceptorChainProcessor).process(any(InterceptorContext.class));

        final StreamProcessingTestWiring streamProcessingTestWiring = new StreamProcessingTestWiring(
                viewStoreJdbcDataSourceProvider,
                interceptorChainProcessorProducer,
                streamErrorStatusHandler,
                streamErrorRepository,
                threadBoundConnectionTransaction,
                micrometerMetricsCounters,
                logger);
        newStreamStatusRepository = streamProcessingTestWiring.newStreamStatusRepository();
        newEventBufferRepository = streamProcessingTestWiring.newEventBufferRepository();
        newSubscriptionManagerDelegate = streamProcessingTestWiring.newSubscriptionManagerDelegate();
    }

    @Test
    public void shouldProcessEveryEventExactlyOnceAndInOrderWhenEventsAndDuplicatesArriveConcurrentlyInAnyOrder() throws Exception {

        final Random random = new Random(3274L);
        final long lastPosition = 150L;

        for (int round = 0; round < 5; round++) {
            final UUID streamId = randomUUID();
            final List<JsonEnvelope> deliveries = new ArrayList<>();
            rangeClosed(1L, lastPosition).forEach(position -> {
                final JsonEnvelope jsonEnvelope = eventAt(streamId, position);
                deliveries.add(jsonEnvelope);
                if (random.nextInt(4) == 0) {
                    deliveries.add(jsonEnvelope);
                }
            });
            Collections.shuffle(deliveries, random);

            final List<Throwable> failures = deliverConcurrently(deliveries);

            assertThat(failures, is(empty()));
            assertThat(handledPositions(streamId), is(allPositionsUpTo(lastPosition)));
            assertThat(streamPosition(streamId), is(lastPosition));
            assertThat(bufferedEventCount(streamId), is(0L));
        }
    }

    @Test
    public void shouldProcessEveryEventExactlyOnceAndInOrderWhenARedeliveryJoinsADrainThatIsStillRunning() throws Exception {

        final UUID streamId = randomUUID();
        final long lastPosition = 60L;
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);

        rangeClosed(2L, lastPosition).forEach(position -> newSubscriptionManagerDelegate.process(eventAt(streamId, position), COMPONENT));
        handlerDelayMillis = 10L;
        handledEventsLatch = new CountDownLatch(10);

        final ExecutorService executorService = Executors.newFixedThreadPool(2);
        try {
            final Future<?> firstDelivery = executorService.submit(() -> newSubscriptionManagerDelegate.process(firstEvent, COMPONENT));
            assertThat(handledEventsLatch.await(TIMEOUT_SECONDS, SECONDS), is(true));
            final Future<?> redelivery = executorService.submit(() -> newSubscriptionManagerDelegate.process(firstEvent, COMPONENT));

            firstDelivery.get(TIMEOUT_SECONDS, SECONDS);
            redelivery.get(TIMEOUT_SECONDS, SECONDS);
        } finally {
            executorService.shutdownNow();
        }

        assertThat(handledPositions(streamId), is(allPositionsUpTo(lastPosition)));
        assertThat(streamPosition(streamId), is(lastPosition));
        assertThat(bufferedEventCount(streamId), is(0L));
    }

    @Test
    public void shouldRollBackTheFailedEventAndCarryOnFromThereWhenTheEventIsRedelivered() throws Exception {

        final UUID streamId = randomUUID();
        final JsonEnvelope firstEvent = eventAt(streamId, 1L);

        rangeClosed(2L, 10L).forEach(position -> newSubscriptionManagerDelegate.process(eventAt(streamId, position), COMPONENT));
        failOncePositions.add(6L);

        assertThrows(StreamProcessingException.class, () -> newSubscriptionManagerDelegate.process(firstEvent, COMPONENT));

        assertThat(handledPositions(streamId), contains(1L, 2L, 3L, 4L, 5L));
        assertThat(streamPosition(streamId), is(5L));
        assertThat(bufferedEventCount(streamId), is(5L));

        newSubscriptionManagerDelegate.process(firstEvent, COMPONENT);

        assertThat(handledPositions(streamId), is(allPositionsUpTo(10L)));
        assertThat(streamPosition(streamId), is(10L));
        assertThat(bufferedEventCount(streamId), is(0L));
    }

    private List<Throwable> deliverConcurrently(final List<JsonEnvelope> deliveries) throws InterruptedException {
        final List<Throwable> failures = new CopyOnWriteArrayList<>();
        final ExecutorService executorService = Executors.newFixedThreadPool(NUMBER_OF_THREADS);
        try {
            final CountDownLatch startTogether = new CountDownLatch(1);
            final List<Future<?>> futures = deliveries.stream()
                    .map(delivery -> executorService.submit(() -> deliverWhenReleased(delivery, startTogether, failures)))
                    .collect(toList());
            startTogether.countDown();
            for (final Future<?> future : futures) {
                waitFor(future, failures);
            }
        } finally {
            executorService.shutdownNow();
        }
        return failures;
    }

    private void deliverWhenReleased(final JsonEnvelope delivery, final CountDownLatch startTogether, final List<Throwable> failures) {
        try {
            startTogether.await();
            newSubscriptionManagerDelegate.process(delivery, COMPONENT);
        } catch (final Exception e) {
            failures.add(e);
        }
    }

    private void waitFor(final Future<?> future, final List<Throwable> failures) throws InterruptedException {
        try {
            future.get(TIMEOUT_SECONDS, SECONDS);
        } catch (final Exception e) {
            failures.add(e);
        }
    }

    private Optional<JsonEnvelope> handle(final InterceptorContext interceptorContext) throws InterruptedException {
        final JsonEnvelope inputEnvelope = interceptorContext.inputEnvelope();
        final UUID streamId = inputEnvelope.metadata().streamId().orElseThrow();
        final long position = inputEnvelope.metadata().position().orElseThrow();

        if (failOncePositions.remove(position)) {
            throw new IllegalStateException("IJ031084: Unable to create connection");
        }

        Thread.sleep(handlerDelayMillis);
        handledPositionsByStream.computeIfAbsent(streamId, newStreamId -> new CopyOnWriteArrayList<>()).add(position);
        handledEventsLatch.countDown();
        return Optional.empty();
    }

    private List<Long> handledPositions(final UUID streamId) {
        return handledPositionsByStream.getOrDefault(streamId, List.of());
    }

    private List<Long> allPositionsUpTo(final long lastPosition) {
        return rangeClosed(1L, lastPosition).boxed().collect(toList());
    }

    private long streamPosition(final UUID streamId) {
        final Optional<StreamStatus> streamStatus = newStreamStatusRepository.find(streamId, SOURCE, COMPONENT);
        final StreamStatus foundStreamStatus = streamStatus.orElseThrow();
        return foundStreamStatus.position();
    }

    private long bufferedEventCount(final UUID streamId) throws SQLException {
        try (final Connection connection = viewStoreDataSource.getConnection();
             final PreparedStatement preparedStatement = connection.prepareStatement("SELECT count(*) FROM stream_buffer WHERE stream_id = ?")) {
            preparedStatement.setObject(1, streamId);
            try (final ResultSet resultSet = preparedStatement.executeQuery()) {
                resultSet.next();
                return resultSet.getLong(1);
            }
        }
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
