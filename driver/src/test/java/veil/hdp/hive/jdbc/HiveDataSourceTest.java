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

import org.junit.jupiter.api.Test;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.sql.SQLException;
import javax.sql.DataSource;

import static org.junit.jupiter.api.Assertions.*;

// what connection pools call on a DataSource before asking it for connections; needs no cluster
public class HiveDataSourceTest {

    @Test
    public void keepsLoginTimeout() throws SQLException {
        HiveDataSource dataSource = new HiveDataSource();
        assertEquals(0, dataSource.getLoginTimeout());

        dataSource.setLoginTimeout(5);
        assertEquals(5, dataSource.getLoginTimeout());

        assertThrows(SQLException.class, () -> dataSource.setLoginTimeout(-1));
    }

    @Test
    public void keepsLogWriter() throws SQLException {
        HiveDataSource dataSource = new HiveDataSource();
        assertNull(dataSource.getLogWriter());

        PrintWriter writer = new PrintWriter(new StringWriter());
        dataSource.setLogWriter(writer);
        assertSame(writer, dataSource.getLogWriter());
    }

    @Test
    public void unwraps() throws SQLException {
        HiveDataSource dataSource = new HiveDataSource();

        assertTrue(dataSource.isWrapperFor(DataSource.class));
        assertSame(dataSource, dataSource.unwrap(HiveDataSource.class));
        assertThrows(SQLException.class, () -> dataSource.unwrap(String.class));
    }
}
