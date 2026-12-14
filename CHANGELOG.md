# Change Log
All notable changes to this project will be documented in this file, which follows the guidelines
on [Keep a CHANGELOG](http://keepachangelog.com/). This project adheres to
[Semantic Versioning](http://semver.org/).

## [Unreleased]

## [25.104.8] - 2026-12-14
### Security
- Updated the parent `maven-framework-parent-pom` to 25.104.6 and `framework` to 25.104.9: guava 33.5.0-jre →
  33.8.0-jre ([CVE-2026-102554](https://www.cve.org/CVERecord?id=CVE-2026-102554)) and org.json 20251224 →
  20260814 ([CVE-2026-59171](https://www.cve.org/CVERecord?id=CVE-2026-59171))

### Changed
- `framework` 25.104.9 can export Micrometer metrics over OTLP to an OpenTelemetry collector, off by default
  ([PEG-3740](https://hmcts.atlassian.net/browse/PEG-3740)), and `maven-framework-parent-pom` 25.104.6 moves to
  `maven-parent-pom` 25.104.3, whose coveralls plugin now resolves its `jakarta.xml.bind-api` dependency

### Fixed
- Draining `stream_buffer` now always starts from the stream's committed position in `stream_status`, not from the
  event that triggered it ([PEG-3274](https://hmcts.atlassian.net/browse/PEG-3274)):
  - a drain that is interrupted part way (for example by the 5 minute transaction timeout, a failure on one event or a
    restart) carries on from where the stream got to when an event is redelivered, instead of stopping straight away
    and leaving the stream stuck again;
  - stale `stream_buffer` rows at or below the stream's position are never walked;
  - the drain stops, and logs a warning, if the stream does not move on, so it can never loop;
  - while the stream has a recorded `stream_error`, a redelivered or replayed older event no longer retries the failed
    buffered event (which used to fail that older delivery too); the drain carries on once the error is fixed;
  - the drain runs outside the JMS delivery's transaction, so if that transaction times out part way through a long
    drain, the drain still finishes instead of failing at its next buffer lookup.
- A stream no longer gets stuck in `stream_buffer` when processing fails after an event's processing has committed,
  for example when the database runs out of connections. The redelivered event used to be ignored as already
  processed, leaving the events after it in the buffer with no `stream_error` and nothing on the DLQ. It now carries
  on processing the buffered events that follow it.

## [25.104.7] - 2026-11-06
### Changed
- Updated the parent `maven-framework-parent-pom` to 25.104.4 and framework to 25.104.7, which move Hibernate ORM
  from 6.6.1.Final to 7.3.2.Final, the version WildFly 40.0.1 ships

## [25.104.6] - 2026-11-03
### Changed
- Update framework to 25.104.6: a failed refresh of the remote Features keeps the previously cached Features and
  logs an error ([PEG-3655](https://hmcts.atlassian.net/browse/PEG-3655))

## [25.104.5] - 2026-10-27
### Security
- Updated the parent `maven-framework-parent-pom` to 25.104.3 and `framework` to 25.104.5, which carry
  jackson 2.21.5 → 2.21.8
  ([CVE-2026-89425](https://www.cve.org/CVERecord?id=CVE-2026-89425),
  [CVE-2026-89407](https://www.cve.org/CVERecord?id=CVE-2026-89407),
  [CVE-2026-91777](https://www.cve.org/CVERecord?id=CVE-2026-91777),
  [CVE-2026-91776](https://www.cve.org/CVERecord?id=CVE-2026-91776),
  [CVE-2026-68497](https://www.cve.org/CVERecord?id=CVE-2026-68497),
  [CVE-2026-83557](https://www.cve.org/CVERecord?id=CVE-2026-83557),
  [CVE-2026-19032](https://www.cve.org/CVERecord?id=CVE-2026-19032))

## [25.104.4] - 2026-09-25
### Changed
- Updated the parent `maven-framework-parent-pom` to 25.104.2 and `framework` to 25.104.4, which carry the
  September 2026 security updates: postgresql 42.7.13, micrometer 1.16.7, log4j 2.25.5, plexus-utils 3.6.2

## [25.104.3] - 2026-09-15
### Changed
- Updated `microservice-framework` to 25.104.3, carrying `framework-libraries` 25.104.3 and its `framework-libraries-bom` entry for `liquibase-postgres-compatibility`. Nothing here consumes it directly; the bump passes the BOM entry on to the platform poms.

## [25.104.2] - 2026-09-14
### Changed
- Updated `microservice-framework` to 25.104.2, which carries `framework-libraries` 25.104.2 and its new `liquibase-postgres-compatibility` module. Nothing here consumes that module directly — the bump keeps the framework chain on the current release.

## [25.104.1] - 2026-09-11
### Changed
- Updated the parent `maven-framework-parent-pom` to 25.104.1 to take the changes from it
- Updated `microservice-framework` to 25.104.1

## [25.104.0] - 2026-09-07
First official (non-milestone) release of the Java 25 / WildFly 40 / Jakarta EE 11 line,
consolidating milestones `25.104.0-M1` to `25.104.0-M6`.

### Changed
- Upgraded to Java 25 / WildFly 40 / Jakarta EE 11 (25.104.x release line)
- Bumped parent `maven-framework-parent-pom` and `framework.version` (microservice-framework) to the released `25.104.0` — Java 25 / Jakarta EE 11 targeting (`java.major.version=25`, `enforcer.java.version.range=[25,)`), Jakarta EE 11 API set, WildFly `40.0.0.Final`, Weld 6, RESTEasy 7, Hibernate ORM 6, Apache Artemis `2.54.0` under the new `org.apache.artemis` groupId, `liquibase.version=5.0.3`, Jackson `2.21.5` (**CVE-2026-54515**), the `org.junit:junit-bom` import, and the relocated `persistence-jpa` module carrying the event-stream self-healing `EntityManagerFlushInterceptor`
- Attached the ByteBuddy agent explicitly for tests: a `maven-dependency-plugin` `properties` execution at `initialize` resolves the agent path, and surefire's `argLine` gains `-javaagent:${net.bytebuddy:byte-buddy-agent:jar}`. Mockito's inline mock maker can no longer self-attach on modern JDKs, so without this the agent is loaded dynamically and warns (and will eventually fail)
- Added root-level `byte-buddy-agent` and `mockito-junit-jupiter` test dependencies
- Set `<skip>true</skip>` on `coveralls-maven-plugin`, and overrode its classpath to `jakarta.xml.bind-api` `2.3.2` — `coveralls-maven-plugin:4.3.0` ships with `2.3.1`, which is unavailable in the CI repository

### Removed
- `liquibase.hub.mode` property — removed in Liquibase 4.12.0, and any JAR bundling 4.12.0 or later rejects it under strict checking, causing the Kubernetes pre-install Liquibase job to time out
- `junit4.version` (`4.13.2`) property, which carried a "needed for deltaspike tests, should be moved to common bom" note — the DeltaSpike JUnit 4 tests are gone, so the property has no remaining users
- Local `jakarta.xml.bind-api.raml.version` property — the value (`2.3.2`) now comes from `maven-framework-parent-pom`, which centralised it so child projects could drop their copies

### Added
- **Fail-fast guard for the event-stream self-healing `EntityManagerFlushInterceptor`** (`subscription-manager`,
  `EntityManagerFlushInterceptorPresenceVerifier`, a CDI `Extension` running at `AfterDeploymentValidation`).
  When event-stream self-healing is enabled, it verifies the `EntityManagerFlushInterceptor` is present on every
  event-listener interceptor chain (the standard `EVENT_LISTENER` and any custom `*_EVENT_LISTENER` component) and
  **fails the deployment** (`addDeploymentProblem`) with a plain-English message if it is missing.
  **Why:** the flush interceptor forces each event-listener's DB changes to flush *within* the handler, so a DB
  error is caught by self-healing, recorded in the error tables, and retried; without it the error only fires at
  container commit — invisible to self-healing — and failing events are silently dropped. It had been accidentally
  dropped more than once (a persistence dependency reworked off the classpath; a custom event-listener component
  building its own chain), with no visible symptom until error capture was needed. The interceptor is matched by
  fully-qualified **class name**, so the check still runs (and fails) even when the module providing it has been
  dropped from the deployment. The check is gated on `isEventStreamSelfHealingEnabled()`: with self-healing off,
  the interceptor is intentionally absent and no verification runs.

### Fixed
- Removed `liquibase.searchPath: CLI` from `event-buffer-liquibase/liquibase.properties` — Liquibase 5.x treats `CLI` as a literal directory path (which doesn't exist), causing `FileNotFoundException` at startup; the embedded classpath changelog does not require an explicit search path
- `FrameworkTestDataSourceFactoryTest`: replaced `getCatalogs()` (returns a `ResultSet` of all catalog names) with `getCatalog()` (returns the current catalog name as a `String`) — the `getCatalogs()` return type is incompatible with `assertThat(..., is("frameworkeventstore"))` under Java 25 / H2 2.x
- Removed the explicit `${liquibase.version}` plugin version from 9 submodule poms, so the parent's `pluginManagement` takes effect

## [21.0.0-M1] - 2026-06-02
### Changed
- Upgraded to Java 21 and Jakarta EE 10 (17.104.x release line)
- Migrated aggregate service, snapshot service, and event source components from `javax.*` to `jakarta.*` namespaces (`SnapshotJdbcRepository`, `DefaultAggregateService`, `SnapshotAwareAggregateService`, `SnapshotAwareEventSourceProducer`, snapshot async observers)
- Removed `BaseTransactionalJunit4Test` helper class from `test-utils-persistence` — obsolete JUnit 4 utility superseded by `HibernateTestEntityManagerProvider`
- Removed `junit:junit` (JUnit 4) dependency from `test-utils-persistence/pom.xml`
- Replaced `javax:javaee-api` with `jakarta.platform:jakarta.jakartaee-api` in `test-utils-persistence/pom.xml`
- Removed `org.hibernate:hibernate-entitymanager` from `test-utils-persistence/pom.xml` — merged into `hibernate-core` in Hibernate 6
### Fixed
- Corrected wrong CDI scope annotation in `SubscriptionsDescriptorsRegistryProducer`: replaced `jakarta.faces.bean.ApplicationScoped` (JSF — functional bug) with `jakarta.enterprise.context.ApplicationScoped`; also migrated remaining `javax.enterprise.inject.Produces` and `javax.inject.Inject` imports to Jakarta equivalents
- Migrated `javax.interceptor.Interceptors` and `javax.inject.Inject` imports to `jakarta.*` in `EventStoreVerificationCommandHandler`
- Migrated `javax.enterprise.*`, `javax.inject.Inject`, and `javax.interceptor.Interceptors` imports to `jakarta.*` in `CatchupObserver`
- Removed redundant `net.bytebuddy:byte-buddy-agent` version override from root `dependencyManagement` — already managed at `${byte-buddy.version}` in `cp-maven-common-bom`
- Updated `StreamErrorPersistenceTest`, `AdvisoryLockDataAccessTest`, `EventDiscoveryConfigTest`, `AccessControllerTest`, `ReplayEventToEventListenerProcessorBeanTest`, and `EventSubscriptionStatusRepositoryTest` to use Jakarta EE 10 APIs and Hibernate 6 compatible patterns

### [17.104.1]  - 2026-03-23
## Added
- Notification-based event linking and publishing via CDI events, enabled via JNDI:
  - event.linking.worker.notified (linking)
  - event.publishing.worker.notified (publishing)
- Bug fixes: dead notifier thread recovery, submit() failure handling
### Changed
- Batch event linking: `EventNumberLinker` now links N events per JTA transaction using JDBC `executeBatch()`,
  configurable via JNDI `event.linking.worker.batch.size` (default 10)

# [17.104.0] - 2025-12-16
### Added
- Added [framework E rollout and rollback SQLs document](event-sourcing/event-repository/event-repository-liquibase/docs/framework-E-sqls.md)
- Catchup can now be run with the id of the event you wish to run catchup from. Catchup
  will ignore events before this event and only catchup this event and events with higher
  event numbers. The event id should be sent to jmx using the `--commandRuntimeId` switch.
  If no eventId is sent then catchup will run from the first event as normal
- Re-introduced the event-number database sequence in case we need to roll back, in which case the
  sequence will be up to date
- Event publishing now also saves events into deprecated published_event table for compatibility with previous event publishing
- New JNDI value `event.publishing.add.event.to.published.event.table.on.publish` to control whether event is also inserted into published_event table. This value is true by default.
- New index on date_created in event_log
- New column `previous_event_number` on `event_log` table
- New column `is_published` on `event_log` table
- New index `idx_event_log_not_sequenced` on `event_log(date_created)`
- New index `idx_event_log_not_published` on `event_log(date_created)`
- New index `idx_event_log_global_sequence` on `event_log(previous_event_number,event_number);`
- New column `previous_event_number` on `event_log` table
- New column `is_published` on `event_log` table
- New index `idx_event_log_not_sequenced` on `event_log(date_created)`
- New index `idx_event_log_not_published` on `event_log(date_created)`
- New index `idx_event_log_global_sequence` on `event_log(previous_event_number,event_number);`
- New REST endpoint that will serve json showing the various framework project versions on the path `/internal/framework/versions`
- New module `framework-libraries-version` that contains a maven generated json file that has this project's version number
### Security
- Updated to latest common-bom for latest third party security fixes:
  - Update commons.beanutils version to **1.11.0** to fix **security vulnerability CVE-2025-48734**
    Detail: https://cwe.mitre.org/data/definitions/284.html
  - Update resteasy version to **3.15.5.Final** to fix **security vulnerability CVE-2023-0482**
    Detail: https://cwe.mitre.org/data/definitions/378.html
  - Update classgraph version to **4.8.112** to fix **security vulnerability CVE-2021-47621**
    Detail: https://cwe.mitre.org/data/definitions/611.html
  - Update commons-lang version to **3.18.0** to fix **security vulnerability CVE-2025-48924**
    Detail: https://cwe.mitre.org/data/definitions/674.html

## Changed
- Fixed CATCHUP will run from specific event_number correctly when the event_id is provided
- Liquibase is_published is not true by default
- Liquibase event_status is now VARCHAR(64)
- Catchup will now ignore events on inactive streams and events that are not marked as `HEALTHY`
- EntityManagerFlushInterceptor will now only flush the EntityManager if a transaction is active
- TransactionHandler will now roll back except if transaction is `STATUS_NO_TRANSACTION`
- The `is_published` flag in event_log table is now true by default.
- `is_published` flag in event_log now set to false when the event is first inserted. Will be set 
  to true once publishing has sent the event to the event topic
- Save of ProcessedEvent will now throw ProcessedEventTrackingException if eventNumber, source or component are not unique
- ReplaySingleEvent JMX commands can now take an optional commandRuntimeString of the component name
  to work with MI contexts
- Configure timeouts for releasing transactional advisory locks in event linking
- Inserts of new events into event_log now explicitly set event_number and previous_event_number
  to NULL, for rollback purposes
- Refactor JsonObject usages to more proper api
- Fix HttpClient lifecycle.
- published_events insertion moved to EventNumberLinker from LinkedEventPublisher
- Catchup now calculates previousEventNumber for each event from the previous row in 
    the event_log table rather than the previous_event_number column.
    This is to allow catchup to run with the new publishing where the previous_event_number
    has not yet been migrated and inserted
- The event-number sequence is clicked forward by one each time we publish a new event
- use popNextEventIdFromPublishQueue to pop event number from publish_queue table
- Used JsonFactory instead of Json.create methods as per https://github.com/jakartaee/jsonp-api/issues/154
- 'is_published' flag on event_log now set to true once an event has been successfully published
- Refactored event publishing;
  - Event numbers now calculated in EventLinkingTimerBean rather that on the insert of the event into event log
  - Advisory locks are used during the calculation of event numbers rather than SELECT FOR UPDATE
  - Metadata in event_log does not contain event numbers. These are added when the event is sent to the event listeners
  - Catchup changed to add event numbers to event on publishing
  - ReplayEventToEventListener changed to add event numbers to event on publishing
  - Event numbers no longer use a database sequence but are calculated from the highest published event number
  - removed `SKIP LOCKED` when querying for earliest unlinked event in event_log table
  - Locking of stream_status table when publishing events, no longer calls error tables updates on locking errors
  - Refactor of event publishing:
    - New timer bean worker and database access for linking events (previous and current event numbers in event_log table)
    - previous_event_number and event_number moved to event_log table
    - Events now exist solely in event_log table, removing the need for published_event
    - Publish queue now reads directly from event_log table and ignores published_event
    - `PublishedEvent` renamed to `LinkedEvent` and fetched directly from event_log table
    - published_event table to be deprecated
    - Runs of `EventLinkingTimerBean` now configured using new jndi values:
      - `event.linking.worker.start.wait.milliseconds`
      - `event.linking.worker.timer.interval.milliseconds`
      - `event.linking.worker.time.between.runs.milliseconds`
    - Runs of `EventPublishingTimerBean` now configured using new jndi values:
      - `event.publishing.worker.start.wait.milliseconds`
      - `event.publishing.worker.timer.interval.milliseconds`
      - `event.publishing.worker.time.between.runs.milliseconds`
  - New jndi values are no longer global can can be configured per context
  
### Removed
- Removed `AnsiSQLEventInsertionStrategy` and `EventInsertionStrategyProducer`
- Removed `event_sequence_seq` database sequence as it's no longer used
- Removed `pre_publish_queue` table from event_store database
- Removed old jndi values used to configure publishing (and replaced with the above)
  - `pre.publish.start.wait.milliseconds`
  - `pre.publish.timer.interval.milliseconds`
  - `pre.publish.timer.max.runtime.milliseconds`
  - `event.dequer.start.wait.milliseconds`
  - `event.dequer.timer.interval.milliseconds`
  - `event.dequer.timer.max.runtime.milliseconds`
- Removed JMX commands:
  - Removed `REBUILD` jmx command and associated classes
  - Removed `VERIFY_REBUILD` jmx command and associated classes
  - Removed `ENABLE_PUBLISHING` jmx command and associated classes
  - Removed `DISABLE_PUBLISHING` jmx command and associated classes
  - Removed `VALIDATE_EVENTS` jmx command and associated classes

# [17.103.1-M6] - 2025-08-14
### Changed
- Add limit 1 to ERRORS_EXIST_FOR_HASH_SQL
- Temporarily disable coveralls whilst its site is down
- TagProvider now uses `EventSourceNameCalculator` to calculate `source` so it will align with `stream_status.source`.

# [17.103.1] - 2025-08-18
### Changed
- Refactoring of error handling to make database access more efficient. These include:
  - Delete of stream errors sql no longer cascades to delete any orphaned hashes. Instead, orphaned hashes are found and deleted if necessary 
  - Locking of stream_status table when publishing events, no longer calls error tables updates on locking errors
  - Streams no longer marked as fixed by default and will only mark as fixed if stream previously broken 
  - We now check that any new error not a repeat of a previous error before updating stream_error tables.
    - If the error is different, we now lock stream_status and updates error details.
    - If the error is same, `markSameErrorHappened(...)` only updates stream_status.updated_at. 
  - We now execute the lock of steam_status table before calculating stream statistics
### Added
- New index 'stream_error.hash.idx' on stream_error.hash column

# [17.103.0] - 2025-07-16
### Added
- Implement micrometer gauges and counters
- Add micrometer counter base class
- New SubscriptionManager class `NewSubscriptionManager`to handle the new way of processing events
- New replacement StreamStatusRepository class for data access of stream_status table
- Add index `stream_status_src_comp_idx` on `stream_status` table to improve stream metrics query
- Update metrics names to match design document specification
- New table stream_statistic to include statistics of streams per source, component and state
- Added StreamStatisticTimerBean to fill stream_statistic every configured milliseconds
- Add framework rest endpoint to fetch streams by errorHash
- New warning log message on application startup that logs whether error handling is enabled or not 
- New REST endpoint to fetch _active_ errors from the stream_error tables
- New REST endpoint to fetch stream errors by streamId and errorId
- Add means of getting micrometer tags for component and list of sources from subscription registry
- Add sql scripts to allow rollback of individual liquibase scripts
- Global tags for micrometer gauges
- Added new unblocked streams gauge
- New counter `events.processed.counter` to update number of events processed metric
### Changed
- Refactor the event buffer to:
  - Run each event sent to the event listeners in its own transaction
  - Update the `stream_status` table with `latest_known_position`
  - Mark stream as 'up_to_date' when all events from event-buffer successfully processed
- New column `latest_known_position` in `stream_status table`
- New column `is_up_to_date` in `stream_status table`
- New liquibase scripts to update stream_status table
- Metrics lookup is now done using `source` and `component`
- Individual Gauges refactored to Factory
- Added framework.events.received to NewSubscriptionManagerDelegate to count correctly
- Added new method `cleanViewStoreErrorTables()` in DatabaseCleaner test utility class to clean the new error tables in the viewstore
- Fetch streams by streamId and hasError
- Refactor NewSubscriptionManager to use EventSourceNameCalculator while calculating source
- Fixed MeterNotFoundException thrown when looking up metrics meter with unknown tags
- Add tags for counters
- Refactor to extract resultSet mapping of StreamStatus for reusability
- Add framework-stream-rest-resources library to event-store-bom
- Add source and component for micrometer counters
- Fix ReplayEventToEventListener, ReplayEventToEventIndexer, CatchUp command execution to work with selfhealing feature
- Insert into stream_buffer table during event publishing is now idempotent
- Update framework to 17.103.0-M2 in order to:
- Change name of jndi value for self-healing from `event.error.handling.enabled` to `event.stream.self.healing.enabled`
- Refactor the event buffer to:
    - Run each event sent to the event listeners in its own transaction
    - Update the `stream_status` table with `latest_known_position`
    - Mark stream as 'up_to_date' when all events from event-buffer successfully processed
- New column `latest_known_position` in `stream_status table`
- New column `is_up_to_date` in `stream_status table`
- New liquibase scripts to update stream_status table
- Release file-service extraction changes (via framework-libraries)
- Insert into stream_buffer table during event publishing is now idempotent
- Change name of jndi value for self-healing from `event.error.handling.enabled` to `event.stream.self.healing.enabled`
- Release file-service extraction changes (via framework-libraries)
### Removed
- Deleted deprecated test helper class `TestJdbcDataSourceProvider`. Class moved to **test-utils-framework-persistence** in **microservices-framework**  

## [17.102.3] - 2025-04-16
### Changed
- Update framework to 17.102.2 for:
  - Extended RestPoller to include custom PollInterval implementation and introduced FibonacciPollWithStartAndMax class

## [17.102.3] - 2025-04-16
### Changed
- Update framework to 17.102.2 for:
  - Extended RestPoller to include custom PollInterval implementation and introduced FibonacciPollWithStartAndMax class

## [17.102.2] - 2025-03-19
### Removed
- Removed error handling from BackwardsCompatibleSubscriptionManager

## [17.102.1] - 2025-03-17
### Changed
 - Update framework to 17.102.1 for:
   - Oversized messages are now logged as `WARN` rather than `ERROR`

## [17.102.0] - 2025-03-12
### Added
- Error handling for event streams:
  - New table `stream_error` in viewstore
  - Exceptions thrown during event processing now stored in stream_error table
  - New nullable column `stream_error_id` in stream status table with constraint on stream_error table
  - New nullable column `stream_error_position` in stream status table
  - Exception stacktraces are parsed to find entries into our code and stored in stream_error table
  - New Interceptor `EntityManagerFlushInterceptor` for EVENT_LISTENER component that will always flush the Hibernate EntityManager to commit viewstore changes to the database
  - New JNDI value `event.error.handling.enabled` with default value of `false` to enable/disable error handling for events
  - Added new `updated_at` column to `stream_status` table
  - The columns `stream_id`, `component_name` and `source` on the `stream_error` table are now unique when combined
  - Inserts into `stream_error` now `DO NOTHING` if a row with the same `stream_id`, `component_name` and `source` on the `stream`error` already exists
  - Inserts into `stream_error` are therefore idempotent
  - Split out the stream_error table into `stream_error` and `stream_error_hash`
  - Errors set into stream_status table are `upserts` to handle the case where no stream yet exists in stream_status
  - Only one error per stream is set into stream_error table
  - Streams are marked as errored in stream_status table using stream_id, source and component
  - `source` and `component` added to StreamError Object
  - Marking a stream as fixed in stream_status table now handles the case when no stream yet exists in stream_status
### Changed
- Bump version to 17.102.x
- Optimised SnapshotJdbcRepository queries to fetch only required data


## [17.101.5] - 2025-01-16
### Changed
- Update microservice-framework to 17.101.6
### Removed
- Removed OWASP cross-site scripting check on html rest parameters introduced in microservice-framework release 17.6.1

## [17.101.4] - 2025-01-09
### Added
- Add dependency for org.ow2.asm version 9.3 (through maven-common-bom)
### Changed
- Update microservice-framework to 17.101.5
- Update framework-libraries to 17.101.2
- Update maven-parent-pom to 17.101.0
- Update postgresql.driver.version to 42.3.2 (through maven-parent-pom)
- Update maven-common-bom to 17.101.1
### Security
- Update com.jayway.json-path to version 2.9.0 to fix **security vulnerability CWE-787**
  Detail: https://cwe.mitre.org/data/definitions/787.html (through maven-common-bom)
- Update commons.io to 2.18.0 to fix security vulnerability CVE-2024-47554
  Detail: https://nvd.nist.gov/vuln/detail/CVE-2024-47554 and https://cwe.mitre.org/data/definitions/400.html

## [17.101.3] - 2024-12-20
### Changed
- Bump microservice-framework to 17.101.4
- Optimised SnapshotJdbcRepository queries to fetch only required data
### Added
- Expose prometheus metrics through /internal/metrics/prometheus endpoint
- Provide timerRegistrar bean to register timer with metricsRegistry
- Save aggregate snapshots asynchronously in the background when we have a large amount of event on a single stream. Default it 50000. This is configurable via JNDI var snapshot.background.saving.threshold
- Add 'liquibase.analytics.enabled: false' to all liquibase.properties files to stop liquibase collecting anonymous analytics if we should ever upgrade to liquibase 4.30.0 or greater. Details can be found here: https://www.liquibase.com/blog/product-update-liquibase-now-collects-anonymous-usage-analytics

## [17.100.8] - 2024-12-14
### Fixed
- Fixed error in RegenerateAggregateSnapshotBean where a closed java Stream was reused

## [17.100.7] - 2024-11-27
### Changed
- Jmx MBean `SystemCommanderMBean` now only takes basic Java Objects to keep the JMX handling interoperable
### Removed
- Removed `JmxCommandParameters` and `CommandRunMode` from JMX SystemCommanderMBean call

## [17.100.6] - 2024-11-27
### Removed
- Removed @MXBean annotation from Jmx interface class to change from MXBean to MBean

## [17.100.4] - 2024-11-22
### Fixed
- Removed test classes erroneously included in framework-command-client.jar
### Changed
- Improved error messages printed whilst running framework-command-client.jar

### Added
- Add correct type descriptions to RebuildSnapshotCommand 

## [17.100.3] - 2024-11-14
### Added
- New column `buffered_at` on the stream_buffer tables to allow for monitoring of stuck stream_buffer events

## [17.100.1] - 2024-11-12
### Changed
- Jmx commands can now have and extra optional String `command-runtime-string` that can ba
  passed to JmxCommandHandlers via the JmxCommandHandling framework
- All JmxCommandHandlers must now have `commandName` String, `commandId` UUID and JmxCommandRuntimeParameters in their method signatures
- Split filestore `content` tables back into two tables of `metadata` and `content` to allow for backwards compatibility with liquibase
### Added
- New parameter 'commandRuntimeString' to JMX commands
- New Jmx command `RebuildSnapshotCommand` and handler that can force hydration and generation of an Aggregate snapshot_
### Fixed
- JdbcResultSetStreamer now correctly streams data using statement.setFetchSize(). The Default fetch size is 200. This can be overridden with JNDI prop jdbc.statement.fetchSize

## [17.6.11] - 2024-10-14
### Fixed
- Fixed spelling mistake in OversizeMessageGuard error message

## [17.6.10] - 2024-10-11
### Added
- New method 'payloadIsNull()' on DefaultJsonEnvelope, to check if the payload is `JsonValue.NULL` or `null`
### Fixed
- Fix where null payloads of JsonEnvelopes get converted to `JsonValue.NULL` and cause a ClassCastException
- All JsonEnvelopes that have null payloads will now:
  - return `JsonValue.NULL` if `getPayload()` is called
  - throw `IncompatibleJsonPayloadTypeException` if `getPayloadAsJsonObject()` is called
  - throw `IncompatibleJsonPayloadTypeException` if `getPayloadAsJsonArray()` is called
  - throw `IncompatibleJsonPayloadTypeException` if `getPayloadAsJsonString()` is called
  - throw `IncompatibleJsonPayloadTypeException` if `getPayloadAsJsonNumber()` is called

## [17.6.9] - 2024-10-08
### Fixed
- Fixed the percentage of times that HIGH, MEDIUM and LOW priority jobs are run

## [17.6.7] - 2024-10-07
### Fixed
- Fixed test library accidentally put on compile scope

## [17.6.6] - 2024-09-25
### Changed
- Update framework-libraries to 17.6.4 in order to
  - Improve the fetching of jobs by priority from the jobstore by retrying with a different priority if the first select returns no jobs

## [17.6.5] - 2024-09-18
### Changed
- Update framework libraries to 17.6.3 in order to:
  - Refactor of File Store to merge file store 'metadata' table into the 'content' table.
  - File Store now only contains one table
  
## [17.6.4] - 2024-09-17
### Changed
- Update framework libraries to 17.6.2 in order to:
  - Update jobstore to process tasks with higher priority first
  - Fix for Jackson single argument constructor issue inspired from  https://github.com/FasterXML/jackson-databind/issues/1498
- The catchup process can now whitelist event sources to catchup
- New Jndi value can be set to `ALLOW_ALL` to allow all
### Added
- New Jndi value `java:global/catchup.event.source.whitelist` for a comma separated list of whitelisted event-sources for catchup.
### Fixed
- Fetch of PublishedEvents during catchup now correctly uses MultipleDataSourcePublishedEventRepository

## [17.6.3] - 2024-07-12
### Changed
- All events pulled from the event queue by the message driven bean now
  check the size of the message, and will log an error if the number of bytes
  is greater than a new jndi value `messaging.jms.oversize.message.threshold.bytes`
- All rest http parameters in the generated rest endpoints are now encoded using owasp to
  protect against cross site scripting

## [17.6.2] - 2024-07-05
### Added
- Adds created_at column to snapshot table and populate this while saving new snapshot
- 
## Changed
## [17.6.1] - 2024-06-18
### Fixed
- Fix transaction problem in ReplayEventToEventListerCommands by moving transaction boundry one layer down 

## [17.6.0] - 2024-06-13
### Fixed
- All streams now only have one (current) snapshot stored in the database. All older snapshots are deleted (CPI-890)
### Changed
- Merged in release-17.x.x branch to keep master up to date
- Update framework to 17.6.0
### Added
- Add REPLAY_EVENT_TO_EVENT_LISTENER and REPLAY_EVENT_TO_EVENT_INDEXER system command handlers to replay single event

## [17.5.1] - 2024-06-12
### Added
- Add maven-sonar-plugin to pluginManagement (through maven-parent-pom)

## [17.5.0] - 2024-06-05
- Update framework to 17.5.0 for:
  - JmsMessageConsumerClientProvider now returns JmsMessageConsumerClient interface rather than the implemening class

## [17.4.8] - 2024-06-04
### Changed
- Add method to SystemCommanderMBean interface to invoke system command without supplying CommandRunMode (through micro-service-framework changes)

## [17.4.6] - 2024-06-03
### Changed
- Break dependency on framework-command-client in test-utils-jmx library (by micro-service-framework changes)

## [17.4.5] - 2024-05-29
### Added
- Add REPLAY_EVENT_TO_EVENT_LISTENER and REPLAY_EVENT_TO_EVENT_INDEXER system command handlers to replay single event
### Changed
- Invoke eventBufferProcessor in transaction while replaying REPLAY_EVENT_TO_EVENT_LISTENER/REPLAY_EVENT_TO_EVENT_INDEXER system commands

## [17.4.4] - 2024-05-15
### Changed
- Release microservice-framework changes for adding junit CloseableResource that manages closing jms resources

## [17.4.3] - 2024-05-13
### Added
- Release micro-service-framework changes for adding jms message clients for effective management of jms resources in integration tests

## [17.4.2] - 2024-02-08
### Changed
- Add jobstore retry migration liquibase script via framework-libraries

## [17.4.1] - 2023-12-12
### Changed
- Add retry mechanism to jobstore via framework-libraries

## [17.4.0] - 2023-12-08
### Changed
- Update framework to 17.4.0

## [17.3.1] - 2023-11-27
### Changed
- Update common-bom to 17.2.1

## [17.3.0] - 2023-11-09
### Added
- Added dependencies required by various contexts to the framework-libraries-bom
- Added unifiedsearch-core and unifiedsearch-client-generator dependencies to framework-bom

## [17.2.0] - 2023-11-03
### Changed
- Centralise all generic library dependencies and versions into maven-common-bom
- Update common-bom to 17.2.0
### Removed
- Removed dependency on apache-drools as it's not used by any of the framework code
### Security
- Update common-bom to fix various security vulnerabilities in org.json, plexus-codehaus, apache-tika and google-guava

## [17.1.3] - 2023-09-06
### Fixed
- Fixed IndexOutOfBoundsException in ProcessedEventStreamSpliterator during catchup

## [17.1.2] - 2023-08-30
### Removed
- Remove `clientId` from the header of all generated Message Driven Beans

## [17.1.1] - 2023-07-19
### Changed
- Update junit to 5, surefire and failsafe plugins

## [17.0.2] - 2023-06-15
### Fixed
- Fix Logging of missing event ranges to only log on debug
- Limit logging of MissingEventRanges logged to sensible maximum number.
### Added
- New JNDI value `catchup.max.number.of.missing.event.ranges.to.log`
### Security
- Update org.json to version 20230227 to fix **security vulnerability CVE-2022-45688**
  Detail: https://nvd.nist.gov/vuln/detail/CVE-2022-45688

## [17.0.2] - 2023-05-30
### Fixed
- Fix batch fetch of processed events to load batches of 'n' events
  into a Java List in memory

## [17.0.1] - 2023-05-10
### Changed
- Update framework-libraries to 17.0.1 in order to:
    - Remove unnecessary logging of 'skipping generation' message in pojo generator


## [17.0.0] - 2023-05-05
### Changed
- Update to Java 17
- Pojo generator fixed to handle null for additionalProperties
- Update common-bom to 17.0.0 in order to:
    - Add byte-buddy 1.12.22 as a replacement for cglib
    - Downgrade h2 to 1.4.196 as 2.x.x is too strict for our tests
- Update framework-libraries to 17.0.0 in order to:
    - Change 'additionalProperties' Map in generated pojos to HashMap to allow serialization
### Removed
- Remove illegal-access argument from surefire plugin from plugin management (through maven-parent-pom 17.0.0-M6)
- Remove illegal-access argument (not valid for java 17) from sure fire plugin


## [11.0.1] - 2023-02-01
### Removed
- Removed unnecessary indexes from event_log table
- Downgraded maven minimum version to 3.3.9 until the pipeline maven version is updated

## [11.0.0] - 2023-01-26
### Changed
- Updated to Java 11
- Bumped version to 11 to match new framework version
- Update to JEE 8
- Updated JdbcBasedEventRepository to insert eventIs into the pre_publish_queue table directly
- Provide constant for artemis healthcheck name
- Provide capability to override destination names while performing artemis healthcheck
- Upgrade framework to access messaging-jms dependency through framework-bom
- Updated slf4j/log4j bridge jar from slf4j-log4j12 to slf4j-reload4j
- MessageProducerClient and MessageConsumerClient are now idempotent when start is called
- Moved healthcheck database table checker into microservices-framework
- Update liquibase to 4.10.0

### Added
- New healthcheck module
- Healthchecks for viewstore, eventstore, jobstore and filestore
- Added new healthcheck for the system database.
- Added healthcheck modules into the event store bom
- Add artemis health check implementation which gets automatically registered by existing healthcheck mechanism

### Removed
- Removed log4j-over-slf4j as it is now replaced by slf4j-reload4j
- Removed all old hamcrest libraries
- Removed strict checking of liquibase.properties files
- Removed the trigger from the event_log table and all related classes and commands
- Removed dependency on liquibase jars from test-utils-persistence

### Security
- Update hibernate version to 5.4.24.Final
- Update jackson.databind version to 2.12.7.1
- Update jackson libraries to 2.12.7
- Update wildfly to version 26.1.2.Final
- Update artemis to version 2.20.0
- Update resteasy-client to version 4.7.7.Final

## [7.2.2] - 2020-11-18
### Changed
- Updated framework to version 7.2.2

## [7.2.1] - 2020-11-18
### Changed
- Updated framework to version 7.2.1

## [7.2.0] - 2020-11-16
### Added
- Added support for FeatureControl toggling by annotating service component
  handler methods with @FeatureControl
### Changed
- Moved timer bean utilities to framework-libraries
- Updated framework to version 7.2.0

## [7.1.4] - 2020-10-16
### Changed
- Updated framework-libraries to version 7.1.5
- Builders of generated pojos now have a `withValuesFrom(...)` method
  to allow the builder to be initialised with the values of another pojo instance

## [7.1.3] - 2020-10-15
### Changed
- Security updates to apache.tika, commons.beanutils, commons.guava and junit in common-bom
- Updated common-bom to 7.1.1

## [7.1.2] - 2020-10-09
### Changed
- The context name is now used for creating JMS destination name if the event
  is an administration event

## [7.1.1] - 2020-09-25
### Changed
- Updated framework-libraries to version 7.1.1

## [7.1.0] - 2020-09-23
### Changed
- Updated parent maven-framework-parent-pom to version 2.0.0
- Updated framework to version 7.1.0
- Moved to new Cloudsmith.io repository for hosting maven artifacts
- Updated encrypted properties in travis.yaml to point to cloudsmith


## [7.0.10] - 2020-09-10
### Changed
- Update framework-libraries to 7.0.11

## [7.0.9] - 2020-08-28
### Changed
- Changed the removal of the event_log trigger to be called by a
  ServletContextListener to fix call happening after database
  connections destroyed


## [7.0.8] - 2020-08-14
### Changed
- Updated framework to 7.0.10

## [7.0.7] - 2020-08-13
### Changed
- Updated framework to 7.0.9

## [7.0.6] - 2020-07-24
### Added
- indexes added to stream_id and position_in_stream in event_log table
### Changed
- DefaultEventStoreDataSourceProvider changed to a singleton,
  so the caching of the DataSource works properly
- Test util class DatabaseCleaner has an additional method
  'cleanEventStoreTables(...)' for truncating specified tables
  in the event-store
- Update framework to 7.0.8

## [7.0.5] - 2020-07-08
### Changed
- Update framework to 7.0.7
- Updated travis.yaml security setting for bintray to use the new cjs user

## [7.0.4] - 2020-06-03
### Changed
- Update framework to 7.0.6

## [7.0.3] - 2020-05-29
### Changed
- Update framework to 7.0.5

## [7.0.2] - 2020-05-27
### Changed
- Update framework to 7.0.4

## [7.0.1] - 2020-05-22
### Removed
- jboss-ejb3-ext-api from dependency-management

## [7.0.0] - 2020-05-22
### Changed
- Changed dependencies on only depend on framework 7.0.3
- Bumped version to 7.0.0 to match other framework libraries

## [2.4.13] - 2020-04-23
### Changed
- Update framework to 6.4.2

## [2.4.12] - 2020-04-23
### Failed Release
- Github issues

## [2.4.11] - 2020-04-14
### Added
- Added a test DataSource for the file-service database

## [2.4.10] - 2020-04-09
### Added
- Added indexes to processed_event table

### Changed
- microservice-framework -> 6.4.1

## [2.4.9] - 2020-03-04
### Changed
- Fail cleanly if exception occurs while accessing subscription event source

## [2.4.8] - 2020-01-29
### Changed
- Inserts into the event-buffer no longer fails if there is a conflict; it just logs a warning

## [2.4.7] - 2020-01-24
### Changed
- Event store now works with multiple event sources
- Event store now compatible with contexts that do not have a command pillar
- Extracted all command pillar SystemCommands into their own module

## [2.4.6] - 2020-01-21
### Added
- Catchup for multiple components now run in order of component and subscription priority
- Added event source name to catchup logger output
### Fixed
- Fixed catchup error where catchup was marked as complete after all subscriptions rather than all components

## [2.4.5] - 2020-01-06
### Removed
- Remove mechanism to also drop/add trigger on SUSPEND/UNSUSPEND as it causes
  many strange ejb database errors

## [2.4.4] - 2020-01-06
### Added
- Added mechanism to also drop/add trigger to event_log table on SUSPEND/UNSUSPEND commands
### Fixed
- Fixed potential problem of a transaction failing during catchup causing catchup to never complete

## [2.4.3] - 2019-12-06
### Changed
- Backpressure added to the event processing queues during catchup
### Fixed
- Verification completion log message now correctly logs if verification of Catchup or of Rebuild

## [2.4.2] - 2019-11-25
### Added
- Catchup Log message to show that all active events are now waiting to be consumed

## [2.4.1] - 2019-11-20
### Changed
- Now batch inserting PublishedEvents on rebuild to speed up the command
- Changed batch size on PublishedEvent rebuild to 1,000 per batch

## [2.4.0] - 2019-11-13
### Added
New SystemCommand VERIFY_REBUILD to verify the results of of the rebuild
- Verifies that the number of active events in event_log matches the number of events in published_event
- Verifies that each event_number in published_event correctly links to an existing previous_event
- Verifies that each active stream has at least one event
### Changed
- SHUTTER command renamed to SUSPEND
- UNSHUTTER command renamed to UNSUSPEND
- The database trigger for publishing on the event_log table is now added on application
  startup and removed on application shut down
- Updated to framework 6.4.0

## [2.3.1] - 2019-11-07
### Fixed
- removed rogue logging of payload during event validation

## [2.3.0] - 2019-11-07
### Added
- Added event_id to the processed_event table to aid debugging of publishing
### Changed
- Event-Store SystemCommands moved into this project to break the dependency on framework

## [2.2.7] - 2019-11-04
### Added
- New command 'ValidatePublishedEventsCommand' and handler for validating all events in
  event_log against their schemas
### Changed
- Updated framework to 6.2.5
- Updated Json Schema Catalog to 1.7.6

## [2.2.6] - 2019-10-30
### Changed
- Improved the event_log query to determine if the renumber of events is complete.
  Changed to use select MAX rather than count(*)

## [2.2.5] - 2019-10-29
### Changed
- Removed asynchronous bean to run catchup queue and replaced with ManagedExecutor

## [2.2.4] - 2019-10-28
### Fixed
- During catchup each event is now processed in a separate transaction

## [2.2.3] - 2019-10-25
### Fixed
- Catchup range processing

## [2.2.2] - 2019-10-24
### Changed
- Pre publish and publish timer beans now run in a separate thread.
- New JNDI boolean values of 'pre.publish.disable' and 'publish.disable' to disable
  the running of PrePublisherTimerBean and PublisherTimerBean respectively
- Error message of event linking verification now gives more accurate error messages
  based on whether the problem is in published_event or processed_event
- New SystemCommands EnablePublishingCommand and DisablePublishingCommand for enabling/disabling the publishing beans
- Catchup will check for all missing events in the processed_event table and Catchup only the missing event ranges

## [2.2.1] - 2019-10-18
### Fixed
- VERIFY_CATCHUP now correctly marks its status as COMMAND_FAILED if any of
  the verification steps fail. Verification warnings are considered successful

## [2.2.0] - 2019-10-15
### Added
- New table in System database 'system_command_status' for storing state of commands
### Changed
- Updated framework to 6.2.0
- All system commands now store their state in the system_command_status table in the system
  database. This is to allow the JMX client to wait until the command has completed or failed
  before it exits.
- Now using CatchupCommand to determine if we are running Event or Indexer catchup
- Converted ShutteringExecutors to use the new ShutteringExecutor interface
- Added commandId to all SystemEvents
- All SystemCommand handlers now take a mandatory UUID, commandId.
- Moved MdcLogger to framework 'jmx-command-handling' module

## [2.1.2] - 2019-10-01
### Changed
- Updated to framework 6.1.1
- All SystemCommand handlers now take a mandatory UUID, commandId.

## [2.1.1] - 2019-09-28
### Added
- New system event 'CatchupProcessingOfEventFailedEvent' fired if processing of any PublishedEvent during catchup fails
### Changed
- All system events moved into their own module 'event-store-management-events'
- Unsuccessful catchups now logged correctly in catchup completion.

## [2.1.0] - 2019-09-26
### Changed
- Subscriptions are no longer run asynchronously during catchup. Change required for MI catchup.
- Event catchup and Indexer catchup now run the same code

## [2.0.25] - 2019-10-08
### Fixed
- Fix single event rebuilding of published_event table

## [2.0.24] - 2019-10-07
### Fixed
- Fix issue where more than 1000 inactive events stops the rebuild process

### Changed
Run the renumbering of events in a batch

## [2.0.23] - 2019-10-04
### Changed
- Updated framework to 6.0.17

## [2.0.22] - 2019-09-24
### Changed
- Catchup verification logging now runs in MDC context

## [2.0.21] - 2019-09-23
### Added
- New SystemCommand to verify the results of running catchup
    - Verifies that the number of active events in event_log matches the number of events in published_event
    - Verifies that the number of events in published_event matches the number of events in processed_event
    - Verifies that the stream_buffer table is empty
    - Verifies that each event_number in published_event correctly links to an existing previous_event
    - Verifies that each event_number in processed_event correctly links to an existing previous_event
    - Verifies that each active stream has at least one event

## [2.0.20] - 2019-09-23
### Fixed
- Fixed name of publish queue trigger

## [2.0.19] - 2019-09-19
### Added
- New SystemCommands AddTrigger and RemoveTrigger to manage the trigger on the event_log table
- MDC logging of the service context for JMX commands

## [2.0.18] - 2019-09-18
### Changed
- Use DefaultEnvelopeProvider in MetadataEventNumberUpdater directly to fix classloading errors during rebuild
- Add logging to catchup processing, log every 1000th event
- Moved the conversion of PublishedEvent to JsonObject for the publishing of catchup inside the multi-threaded code

## [2.0.17] - 2019-09-16
### Changed
- Use DefaultJsonEnvelopeProvider in EventConverted directly to fix classloading errors during rebuild
- The event-source-name is now always calculated from the name of the event and never from its source field

## [2.0.16] - 2019-09-13
### Changed
- Renumbering of events during rebuild is now run in batches to allow shorter transactions

## [2.0.15] - 2019-09-11
### Changed
- Process rebuild in pages of events
- Changed transaction type of EventCatchupProcessorBean to NEVER to fix timeouts for long running transactions
- Reduced the maximum runtime for each iteration of the publishing beans to 450 milliseconds
- Long running transaction during rebuild broken into separate transactions
- Update framework to 6.0.14

## [2.0.14] - 2019-09-08
### Changed
- Update framework to 6.0.12

## [2.0.13] - 2019-09-06
### Changed
- Events are now renumbered according to their date_created order during rebuild

## [2.0.12] - 2019-09-04
### Changed
- If the event source name in the JsonEnvelope is missing is calculated from the event name rather
  than throwing an exception

## [2.0.11] - 2019-08-30
### Changed
- Update framework to 6.0.11

## [2.0.10] - 2019-08-28
### Changed
- Update framework to 6.0.10

## [2.0.9] - 2019-08-21
### Changed
- Update framework to 6.0.9

## [2.0.8] - 2019-08-21
### Changed
- Update framework to 6.0.8

## [2.0.7] - 2019-08-20
### Changed
- Update framework to 6.0.7

## [2.0.6] - 2019-08-19
### Changed
- Update framework to 6.0.6

## [2.0.5] - 2019-08-19
### Changed
- Update framework to 6.0.5

## [2.0.4] - 2019-08-16
### Changed
- Update framework to 6.0.4

## [2.0.3] - 2019-08-16
### Changed
- Update framework to 6.0.3

## [2.0.2] - 2019-08-15
### Changed
- Update framework to 6.0.2

## [2.0.1] - 2019-08-15
### Changed
- Update framework to 6.0.1

## [2.0.0] - 2019-08-15

### Added
- Event Catchup is now Observable using the JEE event system
- Observers for the shutter then catchup process
- Add Shuttering implementation to PublisherTimerBean
- Added an Observer for PublishedEvent Rebuild
- CommandHandlerQueueChecker to check the command handler queue is empty when shuttering
- Added implementation for updating StreamStatus table with component column
- Add Published Event Source
- Add event linked tracking for processed events
- Subscription prioritisation
- Catchup now callable from JMX bean
- Support to for linked events after stream transformation
- Java API to retrieve all stream IDs (active and inactive ones)
- truncate() method to the EventSource interface
- populate() method to the EventSource interface
- Added component to the event buffer to allow it to handle both the event listener and indexer
- Added component column to processed_event table to allow Event Listener and Indexer to create unique primary keys

### Changed
- Catchup and rebuild moved to a new 'event-store-management' module
- Catchup and rebuild now use the new System Command jmx architecture
- Shuttering executors no longer register themselves but are discovered at system startup and registered
- Implement usage of new system database
- Pre-publish and publish timer beans run for a given timer max runtime. The max time can be set with JNDI values "pre.publish.timer.max.runtime.milliseconds" and "event.dequer.timer.max.runtime.milliseconds".
- Renamed subscription-repository to event-tracking
- Add event-buffer-core and event-subscription-registry pom entries
- Moved shuttering from the publishing timer bean into the command api in framework
- Events for catchup and rebuild moved in from framework-api
- Merged event-publisher modules into one
- Event-Buffer functionality with changes to StreamBuffer & StreamStatus tables to support EventIndexer
- PrePublishBean now limits the maximum number of events published per run of the timer bean.
- No longer passing around event store data source JNDI name. Using default name instead
- Simplify datasource usage and setup
- Moved Subscription domain, parsing classes and builders to Framework
- Create concurrent catchup process, replays events on different streams concurrently
- Catchup now returns events from published_event rather than from event_log
- Replaced BackwardsCompatibleJsonSchemaValidator with DummyJsonSchemaValidator in Integration Tests
- Catchup, Rebuild and Index no longer call shutter/unshutter when running
- Improved utility classes for getting Postgres DataSources
- Renamed TestEventInserter to EventStoreDataAccess as an improved test class
- Added a findEventsByStreamId() method to EventStoreDataAccess
- Moved system commands to framework jmx-api
- Updated framework-api to 4.0.1
- Updated framework to 6.0.0
- Updated common-bom to 2.4.0
- Updated utilities to 1.20.1
- Updated test-utils to 1.24.3

## [1.1.3] - 2019-02-04
### Changed
- Update utilities to 1.16.4
- Update test-utils to 1.22.0
- Update framework to 5.1.1
- Update framework-domain to 1.1.1
- Update common-bom to 1.29.0
- Update framework-api to 3.2.0

## [1.1.2] - 2019-01-22
### Added
- JNDI configuration variable to enable/disable Event Catchup

## [1.1.1] - 2019-01-15
### Added
- Event Catchup on startup, where all unknown events are retrieved from the EventSource and played
- An event-number to each event to allow for event catchup
- Added a new TimerBean 'PrePublishBean'
- Added a new auto incrementing column event_number to event_log table
- Subscription event interceptor to update the current event number in the subscriptions table
- New util module
- Subscription repository
- Subscription liquibase for subscription table
- Better logging for event catchup
- A new transaction is started for each event during event catchup
- Event catchup only runs with event listener components
- Indexes to 'name' and 'date_created' columns in the event_log table
- New util module
- Better logging for event catchup
- An event-number to each event to allow for event catchup
- Added a new TimerBean 'PrePublishBean'
- Added a new auto incrementing column event_number to event_log table
- Subscription liquibase for subscription table
- Subscription repository
- Subscription event interceptor to update the current event number in the subscriptions table

### Changed
- Updated publish process to add events into a pre_publish_queue table
- Renamed the sequence_number column in event_stream to position_in_stream
- Renamed the sequence_id column in event_log to position_in_stream
- Tightened up transaction boundaries for event catchup so that each event is run in its own transaction
- Event catchup now delegated to a separate session bean to allow for running in RequestScope
- Current event number is initialised to zero if it does not exist on app startup
- Tightened up transaction boundaries for event catchup so that each event is run in its own transaction
- A new transaction is started for each event during event catchup
- Updated publish process to add events into a pre_publish_queue table
- Renamed the sequence_id column in event_log to position_in_stream
- Renamed the sequence_number column in event_stream to position_in_stream

## [1.0.4] - 2018-11-16
### Changed
- Updated framework-api to 3.0.1
- Updated framework to 5.0.4
- Updated framework-domain to 1.0.3

### Added
- Added a page size when reading stream of events

## [1.0.3] - 2018-11-13
### Changed
- Removed hard coded localhost from test datasource url

## [1.0.2] - 2018-11-09
### Changed
- Update framework to 5.0.3

## [1.0.1] - 2018-11-07
### Changed
- Update framework to 5.0.2

## [1.0.0] - 2018-11-07
### Changed
- Update framework to 5.0.0
- Renamed DatabaseCleaner method to match table name
- Removed the need to have event-source.yaml
- Remove requirement to have a subscription-descriptor.yaml on the classpath
- event-publisher-process to event-store-bom
- New test-utils-event-store module to hold TestEventRepository moved from framework
- Reverted names of event buffer tables to their original names:
  subscription -> stream_status, event-buffer -> stream buffer
- Moved test-utils-persistence into this project from
  [Framework](https://github.com/CJSCommonPlatform/microservice_framework)

### Added
- Extracted project from all event store related modules in Microservices Framework 5.0.0-M1: https://github.com/CJSCommonPlatform/microservice_framework
