package uk.gov.justice.services.event.sourcing.subscription.manager;

import static java.util.Optional.ofNullable;
import static jakarta.transaction.Status.STATUS_ACTIVE;
import static jakarta.transaction.Status.STATUS_NO_TRANSACTION;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

import javax.sql.DataSource;

import jakarta.transaction.NotSupportedException;
import jakarta.transaction.SystemException;
import jakarta.transaction.UserTransaction;

/**
 * A real {@link UserTransaction} for integration tests: begin() binds one database connection to the calling thread
 * until commit() or rollback(), and {@link #transactionAwareDataSource()} hands that same connection to every
 * repository call the thread makes inside the transaction, as the application server does with an enlisted connection.
 * Row locks taken inside a transaction are therefore held until it ends, and a rollback really rolls back.
 * Outside a transaction, the data source hands out ordinary auto-commit connections.
 */
public class ThreadBoundConnectionTransaction implements UserTransaction {

    private final DataSource dataSource;
    private final ThreadLocal<Connection> boundConnection = new ThreadLocal<>();

    public ThreadBoundConnectionTransaction(final DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public void begin() throws NotSupportedException, SystemException {
        if (currentConnection().isPresent()) {
            throw new NotSupportedException("A transaction is already in progress on this thread");
        }
        try {
            final Connection connection = dataSource.getConnection();
            connection.setAutoCommit(false);
            boundConnection.set(connection);
        } catch (final SQLException e) {
            throw systemException("Failed to begin transaction", e);
        }
    }

    @Override
    public void commit() throws SystemException {
        end(Connection::commit);
    }

    @Override
    public void rollback() throws SystemException {
        end(Connection::rollback);
    }

    @Override
    public void setRollbackOnly() throws SystemException {
        throw new SystemException("setRollbackOnly is not supported by this test transaction");
    }

    @Override
    public int getStatus() {
        final Optional<Connection> connection = currentConnection();
        return connection.isPresent() ? STATUS_ACTIVE : STATUS_NO_TRANSACTION;
    }

    @Override
    public void setTransactionTimeout(final int seconds) {
        // transaction timeouts are not simulated
    }

    public DataSource transactionAwareDataSource() {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[]{DataSource.class},
                (proxy, method, arguments) -> "getConnection".equals(method.getName()) && arguments == null
                        ? connectionForCurrentThread()
                        : invoke(method, dataSource, arguments));
    }

    private Connection connectionForCurrentThread() throws SQLException {
        final Optional<Connection> connection = currentConnection();
        return connection.isPresent() ? connectionThatStaysOpen(connection.get()) : dataSource.getConnection();
    }

    private Connection connectionThatStaysOpen(final Connection connection) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                (proxy, method, arguments) -> "close".equals(method.getName())
                        ? resultOfVoidMethod()
                        : invoke(method, connection, arguments));
    }

    /**
     * close() is void, and the JDK requires an InvocationHandler to return null for a void method.
     */
    private Object resultOfVoidMethod() {
        return null;
    }

    private Object invoke(final Method method, final Object target, final Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (final InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private Optional<Connection> currentConnection() {
        return ofNullable(boundConnection.get());
    }

    private void end(final ConnectionAction connectionAction) throws SystemException {
        final Connection connection = currentConnection().orElseThrow(() -> new IllegalStateException("No transaction in progress on this thread"));
        boundConnection.remove();
        try (connection) {
            connectionAction.apply(connection);
        } catch (final SQLException e) {
            throw systemException("Failed to end transaction", e);
        }
    }

    private SystemException systemException(final String message, final SQLException cause) {
        final SystemException systemException = new SystemException(message);
        systemException.initCause(cause);
        return systemException;
    }

    @FunctionalInterface
    private interface ConnectionAction {
        void apply(final Connection connection) throws SQLException;
    }
}
