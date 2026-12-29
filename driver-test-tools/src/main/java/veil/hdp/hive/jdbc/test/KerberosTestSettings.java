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

package veil.hdp.hive.jdbc.test;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * Settings for the Kerberos tests. They need a kerberized HiveServer2 and a KDC, which the docker-hadoop test cluster
 * doesn't have, so each test is skipped unless the properties it needs are set. For example:
 * <pre>
 * mvn verify -Dtest='*Kerberos*' \
 *     -Djava.security.krb5.conf=/etc/krb5.conf \
 *     -Dtest.host=hs2.example.com \
 *     -Dtest.krb5.serverPrincipal=hive/_HOST@EXAMPLE.COM \
 *     -Dtest.krb5.user=alice@EXAMPLE.COM \
 *     -Dtest.krb5.password=...                  (PASSWORD and PREAUTH modes)
 *     -Dtest.krb5.keytab=/path/to/alice.keytab  (KEYTAB mode)
 * </pre>
 * OS mode and the Apache driver tests use the ticket cache, so run {@code kinit} first.
 */
public final class KerberosTestSettings {

    private KerberosTestSettings() {
    }

    public static String serverPrincipal() {
        return required("test.krb5.serverPrincipal");
    }

    public static String user() {
        return required("test.krb5.user");
    }

    public static String password() {
        return required("test.krb5.password");
    }

    public static String keytab() {
        return required("test.krb5.keytab");
    }

    private static String required(String key) {
        String value = System.getProperty(key);
        assumeTrue(value != null && !value.isBlank(), () -> "set -D" + key + " to run this Kerberos test");
        return value;
    }
}
