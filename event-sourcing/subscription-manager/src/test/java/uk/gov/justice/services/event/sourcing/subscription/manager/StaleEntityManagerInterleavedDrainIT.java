package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.util.UUID.randomUUID;
import static java.util.concurrent.Executors.newFixedThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static javax.transaction.Status.STATUS_ACTIVE;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static uk.gov.justice.services.messaging.JsonEnvelope.envelopeFrom;
import static uk.gov.justice.services.messaging.JsonEnvelope.metadataBuilder;
import static uk.gov.justice.services.messaging.JsonObjects.getJsonBuilderFactory;
import static uk.gov.justice.services.test.utils.core.reflection.ReflectionUtil.setField;

import uk.gov.justice.services.core.interceptor.InterceptorChain;
import uk.gov.justice.services.core.interceptor.InterceptorChainProcessor;
import uk.gov.justice.services.core.interceptor.InterceptorChainProcessorProducer;
import uk.gov.justice.services.core.interceptor.InterceptorContext;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorRepository;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorStatusHandler;
import uk.gov.justice.services.jdbc.persistence.ViewStoreJdbcDataSourceProvider;
import uk.gov.justice.services.messaging.JsonEnvelope;
import uk.gov.justice.services.metrics.micrometer.counters.MicrometerMetricsCounters;
import uk.gov.justice.services.persistence.EntityManagerFlushInterceptor;
import uk.gov.justice.services.test.utils.persistence.DatabaseCleaner;
import uk.gov.justice.services.test.utils.persistence.TestJdbcDataSourceProvider;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import javax.json.JsonObject;
import javax.persistence.EntityManager;
import javax.persistence.EntityManagerFactory;
import javax.sql.DataSource;
import javax.transaction.UserTransaction;

import org.hibernate.cfg.AvailableSettings;
import org.hibernate.cfg.Configuration;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.slf4j.Logger;

/**
 * Checks that a JMS delivery that drains the event buffer does not run an event handler on viewstore data that
 * another delivery has since changed (PEG-3274 follow-up: stale EntityManager across interleaved drains).
 *
 * <p>The stream processing is the real code against a real stream_status and stream_buffer, wired as in
 * {@link StreamBufferRedeliveryIT}. The event handler writes a viewstore row through a real Hibernate EntityManager
 * and runs inside the framework's real {@link EntityManagerFlushInterceptor}, as event listener handlers do when
 * self-healing is on. Each delivery gets its own EntityManager, created when the delivery starts and closed when it
 * ends, as the framework's {@code @RequestScoped} EntityManager is for one {@code onMessage}. An
 * application-managed EntityManager keeps its persistence context when a transaction commits, so unless something
 * clears it, an entity read for one event is reused, without a fresh SELECT, for a later event of the same delivery.
 *
 * <p>The two deliveries take turns deterministically. A delivery is paused on the first commit after its handler
 * has handled a chosen position, which is the point between an event's transaction and the drain's next lookup.
 */
@ExtendWith(MockitoExtension.class)
public class StaleEntityManagerInterleavedDrainIT {

    private static final String FRAMEWORK = "framework";
    private static final String HEARING_LANGUAGE_UPDATED = "sjp.events.hearing-language-preference-for-defendant-updated";
    private static final String INTERPRETER_UPDATED = "sjp.events.interpreter-for-defendant-updated";
    private static final String SOURCE = "sjp";
    private static final String COMPONENT = "EVENT_LISTENER";
    private static final long NO_PAUSE = 0L;
    private static final long WAIT_SECONDS = 30L;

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

    private final ThreadLocal<Delivery> currentDelivery = new ThreadLocal<>();
    private final Map<Long, String> deliveryNameByHandledPosition = new ConcurrentHashMap<>();
    private final Map<Long, String> interpreterLanguageSeenByHandledPosition = new ConcurrentHashMap<>();
    private final UUID defendantId = randomUUID();

    private DataSource viewStoreDataSource;
    private EntityManagerFactory entityManagerFactory;
    private NewSubscriptionManagerDelegate newSubscriptionManagerDelegate;

    @BeforeEach
    public void createDefendantRowAndWireStreamProcessing() throws Exception {
        new DatabaseCleaner().cleanViewStoreTables(FRAMEWORK, "stream_status", "stream_buffer", "stream_error", "stream_error_hash");

        viewStoreDataSource = new TestJdbcDataSourceProvider().getViewStoreDataSource(FRAMEWORK);
        createDefendantTableWithOneRow();
        entityManagerFactory = createEntityManagerFactory();

        when(viewStoreJdbcDataSourceProvider.getDataSource()).thenReturn(viewStoreDataSource);
        when(interceptorChainProcessorProducer.produceLocalProcessor(COMPONENT)).thenReturn(interceptorChainProcessor);
        when(userTransaction.getStatus()).thenReturn(STATUS_ACTIVE);
        doAnswer(invocation -> handleInsideTheFlushInterceptor(invocation.getArgument(0)))
                .when(interceptorChainProcessor).process(any(InterceptorContext.class));
        doAnswer(invocation -> pauseIfThisDeliveryHasJustHandledItsPausePosition())
                .when(userTransaction).commit();

        final StreamProcessingTestWiring streamProcessingTestWiring = new StreamProcessingTestWiring(
                viewStoreJdbcDataSourceProvider,
                interceptorChainProcessorProducer,
                streamErrorStatusHandler,
                streamErrorRepository,
                userTransaction,
                micrometerMetricsCounters,
                logger);
        newSubscriptionManagerDelegate = streamProcessingTestWiring.newSubscriptionManagerDelegate();
    }

    @AfterEach
    public void closeEntityManagerFactoryAndDropDefendantTable() throws SQLException {
        entityManagerFactory.close();
        try (final Connection connection = viewStoreDataSource.getConnection();
             final Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS stale_check_defendant");
        }
    }

    @Test
    public void shouldKeepTheInterpreterLanguageThatAnotherDeliveryCommittedPartWayThroughTheDrain() throws Exception {

        runDeliveriesInTurn();

        assertThat(deliveryNameByHandledPosition.get(1L), is("A"));
        assertThat(deliveryNameByHandledPosition.get(2L), is("B"));
        assertThat(deliveryNameByHandledPosition.get(3L), is("A"));

        assertThat(interpreterLanguageInDatabase(), is("french"));
        assertThat(interpreterLanguageSeenByHandledPosition.get(3L), is("french"));
    }

    /**
     * Positions 2 and 3 arrive first and are buffered. Delivery A gets position 1, handles it and is paused after its
     * commit. Delivery B is a redelivery of position 1: it finds it already processed, drains position 2 and is paused
     * after its commit. Delivery A then carries on with its drain and handles position 3, then B finishes.
     */
    private void runDeliveriesInTurn() throws Exception {
        final UUID streamId = randomUUID();
        final JsonEnvelope hearingLanguageEnglish = hearingLanguageUpdatedAt(streamId, 1L, false);
        final JsonEnvelope interpreterFrench = interpreterUpdatedAt(streamId, 2L, "french");
        final JsonEnvelope hearingLanguageWelsh = hearingLanguageUpdatedAt(streamId, 3L, true);

        deliver("early", interpreterFrench, NO_PAUSE);
        deliver("early", hearingLanguageWelsh, NO_PAUSE);

        final Delivery deliveryA = new Delivery("A", entityManagerFactory.createEntityManager(), 1L);
        final Delivery deliveryB = new Delivery("B", entityManagerFactory.createEntityManager(), 2L);

        final ExecutorService executorService = newFixedThreadPool(2);
        try {
            final Future<?> consumerA = executorService.submit(() -> deliver(deliveryA, hearingLanguageEnglish));
            awaitPausedOrRethrowFailure(deliveryA, consumerA);

            final Future<?> consumerB = executorService.submit(() -> deliver(deliveryB, hearingLanguageEnglish));
            awaitPausedOrRethrowFailure(deliveryB, consumerB);

            deliveryA.resume();
            consumerA.get(WAIT_SECONDS, SECONDS);

            deliveryB.resume();
            consumerB.get(WAIT_SECONDS, SECONDS);
        } finally {
            executorService.shutdownNow();
        }
    }

    /**
     * Waits for the delivery to pause. If its thread finishes first, rethrows what it failed with, so the test reports
     * the delivery's own failure rather than a timeout.
     */
    private void awaitPausedOrRethrowFailure(final Delivery delivery, final Future<?> consumer) throws Exception {
        final long deadline = System.nanoTime() + SECONDS.toNanos(WAIT_SECONDS);
        boolean paused = delivery.awaitPausedForMillis(100L);
        while (!paused) {
            if (consumer.isDone()) {
                consumer.get();
                throw new AssertionError("Delivery " + delivery.name() + " finished without reaching its pause");
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Delivery " + delivery.name() + " did not reach its pause");
            }
            paused = delivery.awaitPausedForMillis(100L);
        }
    }

    private void deliver(final String deliveryName, final JsonEnvelope event, final long pauseAfterHandlingPosition) {
        deliver(new Delivery(deliveryName, entityManagerFactory.createEntityManager(), pauseAfterHandlingPosition), event);
    }

    private void deliver(final Delivery delivery, final JsonEnvelope event) {
        currentDelivery.set(delivery);
        try {
            newSubscriptionManagerDelegate.process(event, COMPONENT);
        } finally {
            delivery.close();
            currentDelivery.remove();
        }
    }

    /**
     * Runs the handler inside the framework's EntityManagerFlushInterceptor, within the event's transaction, as the
     * event listener interceptor chain does.
     */
    private Optional<JsonEnvelope> handleInsideTheFlushInterceptor(final InterceptorContext interceptorContext) throws Exception {
        final Delivery delivery = currentDelivery.get();
        final EntityManager entityManager = delivery.entityManager();

        final EntityManagerFlushInterceptor entityManagerFlushInterceptor = new EntityManagerFlushInterceptor();
        setField(entityManagerFlushInterceptor, "entityManager", entityManager);
        setField(entityManagerFlushInterceptor, "userTransaction", userTransaction);

        final InterceptorChain handlerChain = mock(InterceptorChain.class);
        when(handlerChain.processNext(interceptorContext)).thenAnswer(invocation -> handle(interceptorContext));

        entityManager.getTransaction().begin();
        entityManagerFlushInterceptor.process(interceptorContext, handlerChain);
        entityManager.getTransaction().commit();

        final long position = interceptorContext.inputEnvelope().metadata().position().orElseThrow();
        deliveryNameByHandledPosition.put(position, delivery.name());
        delivery.handled(position);
        return Optional.empty();
    }

    private InterceptorContext handle(final InterceptorContext interceptorContext) {
        final JsonEnvelope event = interceptorContext.inputEnvelope();
        final long position = event.metadata().position().orElseThrow();
        final String eventName = event.metadata().name();
        final JsonObject payload = event.payloadAsJsonObject();
        final EntityManager entityManager = currentDelivery.get().entityManager();

        final StaleCheckDefendant defendant = entityManager.find(StaleCheckDefendant.class, defendantId);
        interpreterLanguageSeenByHandledPosition.put(position, defendant.getInterpreterLanguage());
        if (eventName.equals(INTERPRETER_UPDATED)) {
            defendant.setInterpreterLanguage(payload.getString("interpreterLanguage"));
        } else {
            defendant.setSpeakWelsh(payload.getBoolean("speakWelsh"));
        }
        return interceptorContext;
    }

    /**
     * Answers {@code UserTransaction.commit()}. It returns nothing, and Mockito's answer for a void method has to
     * return null.
     */
    private Void pauseIfThisDeliveryHasJustHandledItsPausePosition() throws InterruptedException {
        final Delivery delivery = currentDelivery.get();
        delivery.pauseIfJustHandledPausePosition();
        return null;
    }

    private void createDefendantTableWithOneRow() throws SQLException {
        try (final Connection connection = viewStoreDataSource.getConnection();
             final Statement statement = connection.createStatement()) {
            statement.execute("DROP TABLE IF EXISTS stale_check_defendant");
            statement.execute("CREATE TABLE stale_check_defendant (id UUID PRIMARY KEY, interpreter_language TEXT NOT NULL, speak_welsh BOOLEAN NOT NULL)");
        }
        try (final Connection connection = viewStoreDataSource.getConnection();
             final PreparedStatement preparedStatement = connection.prepareStatement(
                     "INSERT INTO stale_check_defendant (id, interpreter_language, speak_welsh) VALUES (?, 'none', false)")) {
            preparedStatement.setObject(1, defendantId);
            preparedStatement.executeUpdate();
        }
    }

    private String interpreterLanguageInDatabase() throws SQLException {
        try (final Connection connection = viewStoreDataSource.getConnection();
             final PreparedStatement preparedStatement = connection.prepareStatement(
                     "SELECT interpreter_language FROM stale_check_defendant WHERE id = ?")) {
            preparedStatement.setObject(1, defendantId);
            try (final ResultSet resultSet = preparedStatement.executeQuery()) {
                resultSet.next();
                return resultSet.getString("interpreter_language");
            }
        }
    }

    private EntityManagerFactory createEntityManagerFactory() {
        final Configuration configuration = new Configuration();
        configuration.addAnnotatedClass(StaleCheckDefendant.class);
        configuration.getProperties().put(AvailableSettings.DATASOURCE, viewStoreDataSource);
        return configuration.buildSessionFactory();
    }

    private JsonEnvelope hearingLanguageUpdatedAt(final UUID streamId, final long position, final boolean speakWelsh) {
        final JsonObject payload = getJsonBuilderFactory()
                .createObjectBuilder()
                .add("speakWelsh", speakWelsh)
                .build();
        return eventAt(streamId, position, HEARING_LANGUAGE_UPDATED, payload);
    }

    private JsonEnvelope interpreterUpdatedAt(final UUID streamId, final long position, final String interpreterLanguage) {
        final JsonObject payload = getJsonBuilderFactory()
                .createObjectBuilder()
                .add("interpreterLanguage", interpreterLanguage)
                .build();
        return eventAt(streamId, position, INTERPRETER_UPDATED, payload);
    }

    private JsonEnvelope eventAt(final UUID streamId, final long position, final String eventName, final JsonObject payload) {
        return envelopeFrom(
                metadataBuilder()
                        .withId(randomUUID())
                        .withName(eventName)
                        .withStreamId(streamId)
                        .withPosition(position)
                        .withSource(SOURCE),
                payload);
    }

    /**
     * One JMS delivery: its own EntityManager for its whole length, and the position after whose commit it pauses.
     */
    private static class Delivery {

        private final String name;
        private final EntityManager entityManager;
        private final long pauseAfterHandlingPosition;
        private final CountDownLatch paused = new CountDownLatch(1);
        private final CountDownLatch resumed = new CountDownLatch(1);
        private long lastHandledPosition;

        Delivery(final String name, final EntityManager entityManager, final long pauseAfterHandlingPosition) {
            this.name = name;
            this.entityManager = entityManager;
            this.pauseAfterHandlingPosition = pauseAfterHandlingPosition;
        }

        String name() {
            return name;
        }

        EntityManager entityManager() {
            return entityManager;
        }

        void handled(final long position) {
            lastHandledPosition = position;
        }

        void pauseIfJustHandledPausePosition() throws InterruptedException {
            final boolean justHandledPausePosition = pauseAfterHandlingPosition != NO_PAUSE
                    && lastHandledPosition == pauseAfterHandlingPosition
                    && paused.getCount() > 0;
            if (justHandledPausePosition) {
                paused.countDown();
                awaitOrFail(resumed, "Delivery " + name + " was not resumed");
            }
        }

        boolean awaitPausedForMillis(final long millis) throws InterruptedException {
            return paused.await(millis, MILLISECONDS);
        }

        void resume() {
            resumed.countDown();
        }

        void close() {
            entityManager.close();
        }

        private static void awaitOrFail(final CountDownLatch countDownLatch, final String message) throws InterruptedException {
            final boolean reached = countDownLatch.await(WAIT_SECONDS, SECONDS);
            if (!reached) {
                throw new AssertionError(message);
            }
        }
    }
}
