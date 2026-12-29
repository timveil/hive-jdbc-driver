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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hive.jdbc.HiveDriver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import veil.hdp.hive.jdbc.test.AbstractConnectionTest;
import veil.hdp.hive.jdbc.test.KerberosTestSettings;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertThrows;

// uses the ticket cache, so kinit first; skipped unless the test.krb5.* properties are set, see KerberosTestSettings
public class OriginalHiveDriverHttpKerberosConnectionTest extends AbstractConnectionTest {

    // the Apache driver logs in through Hadoop's UserGroupInformation, which reads the ticket cache only when Hadoop's
    // configuration says Kerberos; a client normally gets that from core-site.xml
    @BeforeAll
    public static void useKerberos() {
        UserGroupInformation.setConfiguration(authentication("kerberos"));
    }

    // other tests share this JVM's UserGroupInformation
    @AfterAll
    public static void useSimpleAuth() {
        UserGroupInformation.setConfiguration(authentication("simple"));
    }

    private static Configuration authentication(String method) {
        Configuration configuration = new Configuration(false);
        configuration.set("hadoop.security.authentication", method);
        return configuration;
    }

    @Override
    public Connection createConnection(String host) throws SQLException {
        String url = "jdbc:hive2://" + KerberosTestSettings.host(host) + ":10001/tests;principal=" + KerberosTestSettings.serverPrincipal() + ";transportMode=http;httpPath=cliservice";

        return new HiveDriver().connect(url, new Properties());
    }

    // Apache's driver doesn't implement Connection.abort() or ResultSet.getBytes() on a string column; see
    // OriginalHiveDriverBinaryConnectionTest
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
