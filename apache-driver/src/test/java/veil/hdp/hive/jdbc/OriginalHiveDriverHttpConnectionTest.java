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

import org.apache.hive.jdbc.HiveDriver;
import org.junit.jupiter.api.Test;
import veil.hdp.hive.jdbc.test.AbstractConnectionTest;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertThrows;


public class OriginalHiveDriverHttpConnectionTest extends AbstractConnectionTest {

    @Override
    public Connection createConnection(String host) throws SQLException {

        Properties properties = new Properties();
        properties.setProperty("user", "hive");

        String url = "jdbc:hive2://" + host + ":10001/tests;transportMode=http;httpPath=cliservice";

        return new HiveDriver().connect(url, properties);
    }

    // Apache's driver doesn't implement Connection.abort() or ResultSet.getBytes() on a string column; this
    // driver does. These record the difference instead of failing on it.
    @Override
    @Test
    public void abort() {
        assertThrows(SQLFeatureNotSupportedException.class, super::abort);
    }

    @Override
    @Test
    public void testColumnTypes() {
        assertThrows(SQLFeatureNotSupportedException.class, super::testColumnTypes);
    }
}
