/*
 *    Copyright 2018 Timothy J Veil
 *
 *    Licensed under the Apache License, Version 2.0 (the "License");
 *    you may not use this file except in compliance with the License.
 *    You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 *    Unless required by applicable law or agreed to in writing, software
 *    distributed under the License is distributed on an "AS IS" BASIS,
 *    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *    See the License for the specific language governing permissions and
 *    limitations under the License.
 */

package veil.hdp.hive.jdbc;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import veil.hdp.hive.jdbc.test.BaseTest;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.*;
import java.util.Properties;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

// statement reuse, NULLs, column naming and result paging
public class StatementResultSetTest extends BaseTest {

    private Connection connection;

    @BeforeEach
    public void setUp() throws SQLException {
        Properties properties = new Properties();
        properties.setProperty("user", "hive");

        connection = new HiveDriver().connect("jdbc:hive2://" + getHost() + ":10000/tests", properties);
    }

    @AfterEach
    public void tearDown() throws SQLException {
        if (connection != null) {
            connection.close();
        }
    }

    @Test
    public void reusesStatement() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            ResultSet previous = null;

            for (int i = 1; i <= 3; i++) {
                ResultSet rs = statement.executeQuery("SELECT " + i);

                assertFalse(statement.isClosed());
                assertTrue(rs.next());
                assertEquals(i, rs.getInt(1));

                if (previous != null) {
                    assertTrue(previous.isClosed());
                }

                previous = rs;
            }
        }
    }

    @Test
    public void endsResultsLoop() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            assertTrue(statement.execute("SELECT 1"));
            ResultSet rs = statement.getResultSet();

            assertFalse(statement.getMoreResults());
            assertEquals(-1, statement.getUpdateCount());
            assertNull(statement.getResultSet());
            assertTrue(rs.isClosed());
        }
    }

    @Test
    public void keepsDuplicateColumnNames() throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT a.x, b.x FROM (SELECT 1 AS x) a JOIN (SELECT 2 AS x) b")) {
            ResultSetMetaData metaData = rs.getMetaData();

            assertEquals(2, metaData.getColumnCount());
            assertEquals("x", metaData.getColumnLabel(1));
            assertEquals("x", metaData.getColumnLabel(2));

            assertTrue(rs.next());
            assertEquals(1, rs.getInt(1));
            assertEquals(2, rs.getInt(2));
            // JDBC asks a lookup by name to find the first match, ignoring case
            assertEquals(1, rs.findColumn("X"));
            assertEquals(1, rs.getInt("X"));
        }
    }

    @Test
    public void reportsNulls() throws SQLException {
        String sql = "SELECT CAST(NULL AS INT), CAST(NULL AS BIGINT), CAST(NULL AS DOUBLE), CAST(NULL AS BOOLEAN), "
                + "CAST(NULL AS STRING), CAST(NULL AS DECIMAL(10,2)), 5";

        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            assertTrue(rs.next());

            assertEquals(0, rs.getInt(1));
            assertTrue(rs.wasNull());
            assertNull(rs.getObject(1));
            assertNull(rs.getString(1));
            assertEquals(0L, rs.getLong(2));
            assertTrue(rs.wasNull());
            assertEquals(0d, rs.getDouble(3));
            assertTrue(rs.wasNull());
            assertFalse(rs.getBoolean(4));
            assertTrue(rs.wasNull());
            assertNull(rs.getObject(4));
            assertEquals(0, rs.getInt(5));
            assertTrue(rs.wasNull());
            assertNull(rs.getBigDecimal(6));
            assertEquals(0, rs.getInt(6));
            assertTrue(rs.wasNull());
            assertNull(rs.getObject(1, Integer.class));

            assertEquals(5, rs.getInt(7));
            assertFalse(rs.wasNull());
            assertEquals(5L, rs.getObject(7, Long.class));
            assertEquals("5", rs.getObject(7, String.class));
        }
    }

    @Test
    public void readsBinaryAndChar() throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT CAST('ab' AS BINARY), CAST('abc' AS CHAR(5)), CAST(1.5 AS DECIMAL(4,2))")) {
            assertTrue(rs.next());
            assertArrayEquals("ab".getBytes(StandardCharsets.UTF_8), rs.getBytes(1));
            assertArrayEquals("ab".getBytes(StandardCharsets.UTF_8), rs.getObject(1, byte[].class));
            assertEquals("abc", rs.getString(2).trim());
            assertEquals(new BigDecimal("1.50"), rs.getObject(3, BigDecimal.class));
        }
    }

    @Test
    public void reportsSignedNumbers() throws SQLException {
        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT CAST(1 AS TINYINT), CAST(1 AS SMALLINT), 1, CAST(1 AS BIGINT), CAST(1 AS FLOAT), CAST(1 AS DOUBLE), CAST(1 AS DECIMAL(5,2)), 'a', true")) {
            ResultSetMetaData metaData = rs.getMetaData();

            for (int column = 1; column <= 7; column++) {
                assertTrue(metaData.isSigned(column), metaData.getColumnTypeName(column));
            }

            assertFalse(metaData.isSigned(8));
            assertFalse(metaData.isSigned(9));
        }
    }

    @Test
    public void convertsTextAsUtf8() throws SQLException {
        // Thrift sends strings as UTF-8, whatever the JVM's default charset
        String text = "caf\u00e9 \u65e5\u672c";

        try (Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery("SELECT '" + text + "', CAST('" + text + "' AS BINARY)")) {
            assertTrue(rs.next());
            assertArrayEquals(text.getBytes(StandardCharsets.UTF_8), rs.getBytes(1));
            assertEquals(text, rs.getString(2));
        }
    }

    @Test
    public void readsPastServerPageCap() throws SQLException {
        // HiveServer2 sends at most 10000 rows a page however large the fetch size
        try (Statement statement = connection.createStatement()) {
            statement.setFetchSize(20000);

            try (ResultSet rs = statement.executeQuery("SELECT pos FROM (SELECT posexplode(split(space(24999), ' '))) t")) {
                int rows = 0;

                while (rs.next()) {
                    rows++;
                }

                assertEquals(25000, rows);
            }
        }
    }

    @Test
    public void validatesFetchSize() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            int defaultSize = statement.getFetchSize();

            statement.setFetchSize(0);
            assertEquals(defaultSize, statement.getFetchSize());
            assertThrows(SQLException.class, () -> statement.setFetchSize(-1));
        }
    }

    @Test
    public void checksCursorPosition() throws SQLException {
        try (Statement statement = connection.createStatement()) {
            try (ResultSet empty = statement.executeQuery("SELECT 1 WHERE 1 = 0")) {
                assertFalse(empty.isBeforeFirst());
            }

            ResultSet rs = statement.executeQuery("SELECT 1, 2");

            assertTrue(rs.isBeforeFirst());
            assertThrows(SQLException.class, () -> rs.getInt(1));

            assertTrue(rs.next());
            assertThrows(SQLException.class, () -> rs.getInt(3));
            assertThrows(SQLException.class, () -> rs.getInt(0));

            rs.close();
            assertThrows(SQLException.class, () -> rs.getInt(1));
        }
    }

    @Test
    public void setsQuotedSchema() throws SQLException {
        connection.setSchema("tests");

        try (Statement statement = connection.createStatement()) {
            assertThrows(SQLException.class, () -> connection.setSchema("no_such_db`; SELECT 1; --"));

            try (ResultSet rs = statement.executeQuery("SELECT count(*) FROM tests.data_type_test")) {
                assertTrue(rs.next());
            }
        }
    }

    @Test
    public void cancelsRunningQuery() throws Exception {
        ExecutorService executor = Executors.newSingleThreadExecutor();

        try (Statement statement = connection.createStatement()) {
            long start = System.nanoTime();
            Future<?> query = executor.submit(() -> statement.executeQuery("SELECT reflect('java.lang.Thread', 'sleep', CAST(120000 AS BIGINT))"));

            TimeUnit.SECONDS.sleep(5);
            assertFalse(query.isDone(), "the query should still be running when it is cancelled");

            statement.cancel();

            Exception failure = assertThrows(Exception.class, () -> query.get(60, TimeUnit.SECONDS));
            assertInstanceOf(SQLException.class, failure.getCause());
            assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start) < 60);
        } finally {
            executor.shutdownNow();
        }
    }
}
