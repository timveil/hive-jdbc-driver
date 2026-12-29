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

import veil.hdp.hive.jdbc.thrift.HiveThriftException;

import java.sql.SQLException;

public class HiveSQLException extends SQLException {
    private static final long serialVersionUID = -7971777991465574600L;


    public HiveSQLException(String reason) {
        super(reason);
    }

    public HiveSQLException(String reason, Throwable cause) {
        super(reason, cause);
    }

    public HiveSQLException(String reason, String sqlState, int vendorCode, Throwable cause) {
        super(reason, sqlState, vendorCode, cause);
    }

    /**
     * Runs a call that reaches the Thrift layer, whose exceptions are unchecked, and rethrows them as the
     * SQLException that JDBC callers are written to catch. Hive's SQLState and error code are kept.
     */
    public static <T> T translate(SqlCall<T> call) throws SQLException {
        try {
            return call.call();
        } catch (HiveThriftException e) {
            throw new HiveSQLException(e.getMessage(), e.getSqlState(), e.getErrorCode(), e);
        } catch (HiveException e) {
            throw new HiveSQLException(e.getMessage(), e);
        }
    }

    @FunctionalInterface
    public interface SqlCall<T> {
        T call() throws SQLException;
    }

}
