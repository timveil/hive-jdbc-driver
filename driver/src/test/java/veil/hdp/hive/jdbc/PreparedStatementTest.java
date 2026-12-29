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
import java.sql.*;
import java.time.LocalDate;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.*;

// parameter binding, batches and the JDBC details tools and connection pools rely on
public class PreparedStatementTest extends BaseTest {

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
    public void bindsValuesAsLiterals() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT ?, ?, ?, ?, ?, '?' AS q")) {
            statement.setString(1, "it's a \\' OR 1=1 -- test");
            statement.setBigDecimal(2, new BigDecimal("12345678901234567890.12"));
            statement.setObject(3, LocalDate.of(2026, 12, 29));
            statement.setNull(4, Types.VARCHAR);
            statement.setObject(5, 42L);

            try (ResultSet rs = statement.executeQuery()) {
                assertTrue(rs.next());
                assertEquals("it's a \\' OR 1=1 -- test", rs.getString(1));
                assertEquals(new BigDecimal("12345678901234567890.12"), rs.getBigDecimal(2));
                assertEquals("2026-12-29", rs.getString(3));
                assertNull(rs.getString(4));
                assertEquals(42L, rs.getLong(5));
                assertEquals("?", rs.getString(6));
            }
        }
    }

    @Test
    public void unsetParameterFails() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT ?, ?")) {
            statement.setInt(1, 1);

            SQLException e = assertThrows(SQLException.class, statement::executeQuery);
            assertEquals("07001", e.getSQLState());
        }
    }

    @Test
    public void parameterIndexOutOfRangeFails() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT ?")) {
            assertThrows(SQLException.class, () -> statement.setInt(2, 1));
        }
    }

    @Test
    public void describesParameters() throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT ? FROM data_type_test WHERE col_string = '?' AND col_int = ?")) {
            assertNull(statement.getMetaData());

            ParameterMetaData metaData = statement.getParameterMetaData();
            assertEquals(2, metaData.getParameterCount());
            assertEquals(ParameterMetaData.parameterModeIn, metaData.getParameterMode(1));
            assertThrows(SQLException.class, () -> metaData.getParameterType(3));
        }
    }

    @Test
    public void runsBatches() throws SQLException {
        String table = "batch_test_" + System.nanoTime();

        try (Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE " + table + " (id INT, name STRING)");

            try (PreparedStatement insert = connection.prepareStatement("INSERT INTO " + table + " VALUES (?, ?)")) {
                insert.setInt(1, 1);
                insert.setString(2, "one");
                insert.addBatch();
                insert.setInt(1, 2);
                insert.setString(2, "two");
                insert.addBatch();

                assertArrayEquals(new int[]{1, 1}, insert.executeBatch());
                assertThrows(SQLException.class, () -> insert.addBatch("SELECT 1"));
            }

            try (ResultSet rs = statement.executeQuery("SELECT count(*) FROM " + table)) {
                assertTrue(rs.next());
                assertEquals(2, rs.getLong(1));
            }
        } finally {
            try (Statement statement = connection.createStatement()) {
                statement.execute("DROP TABLE IF EXISTS " + table);
            }
        }
    }

    @Test
    public void unwrapsToItself() throws SQLException {
        assertTrue(connection.isWrapperFor(HiveConnection.class));
        assertSame(connection, connection.unwrap(HiveConnection.class));
        assertFalse(connection.isWrapperFor(String.class));
        assertThrows(SQLException.class, () -> connection.unwrap(String.class));

        DatabaseMetaData metaData = connection.getMetaData();
        assertTrue(metaData.isWrapperFor(DatabaseMetaData.class));
    }
}
