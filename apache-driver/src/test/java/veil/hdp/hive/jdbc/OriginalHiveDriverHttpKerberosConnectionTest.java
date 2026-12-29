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
import veil.hdp.hive.jdbc.test.AbstractConnectionTest;
import veil.hdp.hive.jdbc.test.KerberosTestSettings;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

// uses the ticket cache, so kinit first; skipped unless the test.krb5.* properties are set, see KerberosTestSettings
public class OriginalHiveDriverHttpKerberosConnectionTest extends AbstractConnectionTest {

    @Override
    public Connection createConnection(String host) throws SQLException {
        String url = "jdbc:hive2://" + host + ":10001/tests;principal=" + KerberosTestSettings.serverPrincipal() + ";transportMode=http;httpPath=cliservice";

        return new HiveDriver().connect(url, new Properties());
    }
}
