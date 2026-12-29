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

import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import veil.hdp.hive.jdbc.utils.Constants;
import veil.hdp.hive.jdbc.utils.DriverUtils;
import veil.hdp.hive.jdbc.utils.PropertyUtils;
import veil.hdp.hive.jdbc.utils.VersionUtils;

import java.sql.*;
import java.text.MessageFormat;
import java.util.Properties;

public class HiveDriver implements Driver {

    private static final Logger log = LogManager.getLogger(HiveDriver.class);
    private static final String NOT_PROVIDED = "NOT PROVIDED";
    private static final String UNKNOWN = "UNKNOWN";

    static {
        try {

            DriverManager.registerDriver(new HiveDriver());

            log.info("driver [{}] has been registered.", HiveDriver.class.getName());

        } catch (SQLException e) {
            log.error(e.getMessage(), e);
        }
    }

    public static SQLFeatureNotSupportedException notImplemented(Class<?> callClass, String functionName, String reason) {
        return new SQLFeatureNotSupportedException(MessageFormat.format("Method [{0}] is not implemented. Reason: [{1}]", callClass.getName() + '.' + functionName, reason));
    }

    public static SQLFeatureNotSupportedException notImplemented(Class<?> callClass, String functionName) {
        return notImplemented(callClass, functionName, NOT_PROVIDED);
    }

    public static SQLFeatureNotSupportedException notImplemented(Class<?> callClass) {
        return notImplemented(callClass, UNKNOWN);
    }

    private static Connection connect(Properties properties) {

        PropertyUtils.printProperties(properties);

        System.setProperty(Constants.SUN_SECURITY_KRB5_DEBUG, HiveDriverProperty.KERBEROS_DEBUG_ENABLED.get(properties));
        System.setProperty(Constants.JAVAX_SECURITY_AUTH_USE_SUBJECT_CREDS_ONLY, HiveDriverProperty.KERBEROS_USE_SUBJECT_CREDENTIALS_ONLY.get(properties));

        return HiveConnection.builder().properties(properties).build();
    }


    public Connection connect(String url, Properties info) throws SQLException {

        log.info("connecting to hive version [{}] with thrift protocol version [{}].  Please ensure these match your HiveServer2 instance or unexpected errors and behavior may occur.",
                PropertyUtils.getInstance().getValue("hive.version"),
                PropertyUtils.getInstance().getValue("thrift.protocol.version.default"));

        String trimmedUrl = StringUtils.trimToNull(url);

        if (acceptsURL(trimmedUrl)) {
            // building the properties can run zookeeper discovery, which fails with unchecked exceptions too
            return HiveSQLException.translate(() -> connect(DriverUtils.buildProperties(trimmedUrl, info)));
        }

        return null;
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) throws SQLException {
        return DriverUtils.buildDriverPropertyInfo(url, info);
    }

    @Override
    public int getMajorVersion() {
        return VersionUtils.getDriverMajorVersion();
    }

    @Override
    public int getMinorVersion() {
        return VersionUtils.getDriverMinorVersion();
    }

    @Override
    public boolean jdbcCompliant() {
        return Boolean.FALSE;
    }

    @Override
    public java.util.logging.Logger getParentLogger() throws SQLFeatureNotSupportedException {
        throw notImplemented(this.getClass(), "getParentLogger", "This driver uses Log4J2 instead of JUL directly for performance reasons");
    }

    public boolean acceptsURL(String url) throws SQLException {
        return DriverUtils.acceptURL(url);
    }


}
