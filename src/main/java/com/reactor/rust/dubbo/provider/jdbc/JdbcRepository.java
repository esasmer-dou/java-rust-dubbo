package com.reactor.rust.dubbo.provider.jdbc;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public abstract class JdbcRepository implements AutoCloseable {

    private final DataSource dataSource;
    private final boolean schemaInit;
    private volatile boolean initialized;

    protected JdbcRepository(DataSource dataSource, boolean schemaInit) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.schemaInit = schemaInit;
    }

    protected final void ensureInitialized() {
        if (!schemaInit || initialized) {
            return;
        }
        synchronized (this) {
            if (initialized) {
                return;
            }
            try (Connection connection = dataSource.getConnection()) {
                initializeSchema(connection);
                initialized = true;
            } catch (Exception e) {
                throw new IllegalStateException("JDBC schema initialization failed", e);
            }
        }
    }

    protected void initializeSchema(Connection connection) throws Exception {
        // Default: no schema bootstrap.
    }

    protected final com.reactor.rust.jdbc.JdbcTransactions transactions() {
        return new com.reactor.rust.jdbc.JdbcTransactions(dataSource, this::ensureInitialized);
    }

    protected final <T> List<T> query(
            String operation,
            String sql,
            SqlBinder binder,
            RowMapper<T> mapper) {
        ensureInitialized();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet resultSet = statement.executeQuery()) {
                List<T> rows = new ArrayList<>();
                while (resultSet.next()) {
                    rows.add(mapper.map(resultSet));
                }
                return rows;
            }
        } catch (Exception e) {
            throw new IllegalStateException(operation + " failed", e);
        }
    }

    /** Visits at most maxRows on this thread; no cursor or mapped row is retained here. */
    protected final <T> int forEachRow(
            String operation,
            String sql,
            SqlBinder binder,
            RowMapper<T> mapper,
            int maxRows,
            RowSink<T> sink) {
        if (maxRows < 1) throw new IllegalArgumentException("maxRows must be positive");
        Objects.requireNonNull(binder, "binder");
        Objects.requireNonNull(mapper, "mapper");
        Objects.requireNonNull(sink, "sink");
        ensureInitialized();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setMaxRows(maxRows);
            statement.setFetchSize(maxRows);
            binder.bind(statement);
            try (ResultSet resultSet = statement.executeQuery()) {
                int count = 0;
                while (count < maxRows) {
                    if (Thread.currentThread().isInterrupted()) {
                        throw new InterruptedException("JDBC row query interrupted");
                    }
                    if (!resultSet.next()) break;
                    count++;
                    if (!sink.accept(mapper.map(resultSet))) break;
                }
                return count;
            }
        } catch (Exception e) {
            throw new IllegalStateException(operation + " failed", e);
        }
    }

    protected final <T> T queryOne(
            String operation,
            String sql,
            SqlBinder binder,
            RowMapper<T> mapper,
            T emptyValue) {
        ensureInitialized();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            try (ResultSet resultSet = statement.executeQuery()) {
                return resultSet.next() ? mapper.map(resultSet) : emptyValue;
            }
        } catch (Exception e) {
            throw new IllegalStateException(operation + " failed", e);
        }
    }

    protected final int update(String operation, String sql, SqlBinder binder) {
        ensureInitialized();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            return statement.executeUpdate();
        } catch (Exception e) {
            throw new IllegalStateException(operation + " failed", e);
        }
    }

    @Override
    public void close() {
        if (dataSource instanceof AutoCloseable closeable) {
            try {
                closeable.close();
            } catch (Exception e) {
                throw new IllegalStateException("JDBC datasource close failed", e);
            }
        }
    }

    @FunctionalInterface
    public interface SqlBinder {
        void bind(PreparedStatement statement) throws Exception;

        static SqlBinder none() {
            return statement -> {};
        }
    }

    @FunctionalInterface
    public interface RowMapper<T> {
        T map(ResultSet row) throws Exception;
    }

    @FunctionalInterface
    public interface RowSink<T> {
        /** Return false to stop after this row. The cursor is always closed before returning. */
        boolean accept(T row) throws Exception;
    }

}
