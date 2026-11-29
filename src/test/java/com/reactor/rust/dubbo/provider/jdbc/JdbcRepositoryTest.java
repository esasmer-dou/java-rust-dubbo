package com.reactor.rust.dubbo.provider.jdbc;

import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class JdbcRepositoryTest {
    @Test
    void visitsBoundedRowsSynchronouslyAndClosesBeforeReturning() {
        var jdbc = new JdbcProbe(5);
        var delivered = new AtomicInteger();
        int count = new Repository(jdbc).rows(2, row -> {
            assertFalse(jdbc.rowsClosed);
            assertFalse(jdbc.connectionClosed);
            assertEquals(delivered.incrementAndGet(), row);
            return true;
        });
        assertEquals(2, count);
        assertEquals(2, delivered.get());
        assertEquals(2, jdbc.nextCalls);
        assertEquals(2, jdbc.maxRows);
        assertEquals(2, jdbc.fetchSize);
        assertEquals(1, jdbc.queries);
        assertEquals("segment", jdbc.argument);
        jdbc.assertClosed();
    }

    @Test
    void emptyAndCancelledCursorsCloseWithoutReadingRemainingRows() {
        var empty = new JdbcProbe(0);
        assertEquals(0, new Repository(empty).rows(4, row -> fail("unexpected row")));
        assertEquals(1, empty.nextCalls);
        empty.assertClosed();

        var cancelled = new JdbcProbe(5);
        assertEquals(1, new Repository(cancelled).rows(4, row -> false));
        assertEquals(1, cancelled.nextCalls);
        cancelled.assertClosed();
    }

    @Test
    void bindingQueryCursorMappingAndSinkFailuresReleaseOwnedResources() {
        for (String stage : List.of("bind", "execute", "next", "map", "sink")) {
            var jdbc = new JdbcProbe(2);
            jdbc.failureStage = stage;
            var failure = assertThrows(IllegalStateException.class,
                    () -> new Repository(jdbc).rows(2, row -> {
                        jdbc.fail("sink");
                        return true;
                    }), stage);
            assertEquals("Read rows failed", failure.getMessage());
            assertInstanceOf(SQLException.class, failure.getCause());
            assertTrue(jdbc.statementClosed, stage);
            assertTrue(jdbc.connectionClosed, stage);
            assertEquals(!stage.equals("bind") && !stage.equals("execute"), jdbc.rowsClosed, stage);
            assertEquals(stage.equals("bind") ? 0 : 1, jdbc.queries, stage);
        }
    }

    @Test
    void interruptedCallbackDoesNotConsumeAnotherRowOrClearInterrupt() {
        var jdbc = new JdbcProbe(3);
        try {
            var failure = assertThrows(IllegalStateException.class,
                    () -> new Repository(jdbc).rows(3, row -> {
                        Thread.currentThread().interrupt();
                        return true;
                    }));
            assertInstanceOf(InterruptedException.class, failure.getCause());
            assertTrue(Thread.currentThread().isInterrupted());
            assertEquals(1, jdbc.nextCalls);
            jdbc.assertClosed();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void invalidBoundIsRejectedBeforeBorrowing() {
        var jdbc = new JdbcProbe(1);
        assertThrows(IllegalArgumentException.class, () -> new Repository(jdbc).rows(0, row -> true));
        assertEquals(0, jdbc.borrows);
    }

    private static final class Repository extends JdbcRepository {
        private final JdbcProbe jdbc;

        Repository(JdbcProbe jdbc) {
            super(jdbc.dataSource(), false);
            this.jdbc = jdbc;
        }

        int rows(int limit, RowSink<Integer> sink) {
            return forEachRow("Read rows", "select value where segment = ?", statement -> {
                jdbc.fail("bind");
                statement.setString(1, "segment");
            }, row -> {
                jdbc.fail("map");
                return row.getInt(1);
            }, limit, sink);
        }
    }

    private static final class JdbcProbe {
        final int total;
        final List<String> closes = new ArrayList<>();
        int borrows, queries, nextCalls, maxRows, fetchSize;
        String argument, failureStage;
        boolean rowsClosed, statementClosed, connectionClosed;

        JdbcProbe(int total) { this.total = total; }

        void fail(String stage) throws SQLException {
            if (stage.equals(failureStage)) throw new SQLException(stage);
        }

        DataSource dataSource() {
            ResultSet rows = proxy(ResultSet.class, (method, args) -> switch (method) {
                case "next" -> {
                    fail("next");
                    yield ++nextCalls <= total;
                }
                case "getInt" -> nextCalls;
                case "close" -> { rowsClosed = true; closes.add("rows"); yield null; }
                default -> throw new AssertionError(method);
            });
            PreparedStatement statement = proxy(PreparedStatement.class, (method, args) -> switch (method) {
                case "setMaxRows" -> { maxRows = (int) args[0]; yield null; }
                case "setFetchSize" -> { fetchSize = (int) args[0]; yield null; }
                case "setString" -> { argument = (String) args[1]; yield null; }
                case "executeQuery" -> { queries++; fail("execute"); yield rows; }
                case "close" -> { statementClosed = true; closes.add("statement"); yield null; }
                default -> throw new AssertionError(method);
            });
            Connection connection = proxy(Connection.class, (method, args) -> switch (method) {
                case "prepareStatement" -> {
                    assertEquals("select value where segment = ?", args[0]);
                    yield statement;
                }
                case "close" -> { connectionClosed = true; closes.add("connection"); yield null; }
                default -> throw new AssertionError("Unexpected connection change: " + method);
            });
            return proxy(DataSource.class, (method, args) -> {
                if (!method.equals("getConnection")) throw new AssertionError(method);
                borrows++;
                return connection;
            });
        }

        void assertClosed() {
            assertEquals(List.of("rows", "statement", "connection"), closes);
        }
    }

    @FunctionalInterface
    private interface Call { Object invoke(String method, Object[] args) throws Throwable; }

    private static <T> T proxy(Class<T> type, Call call) {
        return type.cast(Proxy.newProxyInstance(JdbcRepositoryTest.class.getClassLoader(),
                new Class<?>[]{type}, (instance, method, args) -> call.invoke(method.getName(), args)));
    }
}
