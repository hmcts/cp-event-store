package uk.gov.justice.services.event.sourcing.subscription.manager;

import static uk.gov.justice.services.test.utils.core.reflection.ReflectionUtil.setField;

import uk.gov.justice.services.common.converter.jackson.ObjectMapperProducer;
import uk.gov.justice.services.common.util.UtcClock;
import uk.gov.justice.services.core.interceptor.InterceptorChainProcessorProducer;
import uk.gov.justice.services.event.buffer.core.repository.streambuffer.NewEventBufferRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.NewStreamStatusRepository;
import uk.gov.justice.services.event.buffer.core.repository.subscription.NewStreamStatusRowMapper;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorRepository;
import uk.gov.justice.services.event.sourcing.subscription.error.StreamErrorStatusHandler;
import uk.gov.justice.services.event.sourcing.subscription.manager.cdi.InterceptorContextProvider;
import uk.gov.justice.services.eventsourcing.util.messaging.EventSourceNameCalculator;
import uk.gov.justice.services.jdbc.persistence.ViewStoreJdbcDataSourceProvider;
import uk.gov.justice.services.messaging.DefaultJsonObjectEnvelopeConverter;
import uk.gov.justice.services.metrics.micrometer.counters.MicrometerMetricsCounters;

import jakarta.transaction.UserTransaction;

import org.slf4j.Logger;

/**
 * Wires the real stream processing classes (stream_status, stream_buffer, ordering, buffering, draining) for the
 * stream buffer integration tests. The event handler, the transaction, error recording, metrics and logging are
 * supplied by the test.
 */
public class StreamProcessingTestWiring {

    private final NewStreamStatusRepository newStreamStatusRepository = new NewStreamStatusRepository();
    private final NewEventBufferRepository newEventBufferRepository = new NewEventBufferRepository();
    private final BufferedEventFactory bufferedEventFactory = new BufferedEventFactory();
    private final NewSubscriptionManagerDelegate newSubscriptionManagerDelegate = new NewSubscriptionManagerDelegate();

    public StreamProcessingTestWiring(
            final ViewStoreJdbcDataSourceProvider viewStoreJdbcDataSourceProvider,
            final InterceptorChainProcessorProducer interceptorChainProcessorProducer,
            final StreamErrorStatusHandler streamErrorStatusHandler,
            final StreamErrorRepository streamErrorRepository,
            final UserTransaction userTransaction,
            final MicrometerMetricsCounters micrometerMetricsCounters,
            final Logger logger) {

        final UtcClock clock = new UtcClock();
        final EventSourceNameCalculator eventSourceNameCalculator = new EventSourceNameCalculator();
        final EventProcessingStatusCalculator eventProcessingStatusCalculator = new EventProcessingStatusCalculator();

        final DefaultJsonObjectEnvelopeConverter jsonObjectEnvelopeConverter = new DefaultJsonObjectEnvelopeConverter();
        setField(jsonObjectEnvelopeConverter, "objectMapper", new ObjectMapperProducer().objectMapper());

        final TransactionHandler transactionHandler = new TransactionHandler();
        setField(transactionHandler, "logger", logger);

        setField(newStreamStatusRepository, "streamStatusRowMapper", new NewStreamStatusRowMapper());
        setField(newStreamStatusRepository, "viewStoreJdbcDataSourceProvider", viewStoreJdbcDataSourceProvider);

        setField(newEventBufferRepository, "viewStoreJdbcDataSourceProvider", viewStoreJdbcDataSourceProvider);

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

        setField(newSubscriptionManagerDelegate, "eventBufferAwareSubscriptionEventProcessor", eventBufferAwareSubscriptionEventProcessor);
        setField(newSubscriptionManagerDelegate, "streamStatusService", streamStatusService);
        setField(newSubscriptionManagerDelegate, "micrometerMetricsCounters", micrometerMetricsCounters);
        setField(newSubscriptionManagerDelegate, "eventSourceNameCalculator", eventSourceNameCalculator);
    }

    public NewStreamStatusRepository newStreamStatusRepository() {
        return newStreamStatusRepository;
    }

    public NewEventBufferRepository newEventBufferRepository() {
        return newEventBufferRepository;
    }

    public BufferedEventFactory bufferedEventFactory() {
        return bufferedEventFactory;
    }

    public NewSubscriptionManagerDelegate newSubscriptionManagerDelegate() {
        return newSubscriptionManagerDelegate;
    }
}
