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

import java.sql.SQLException;
import java.sql.Types;

// Hive can't describe a statement's parameters before running it, so only the count is known. Every parameter is
// reported as a nullable input of unknown type, which JDBC tools treat as VARCHAR.
public class HiveParameterMetaData extends AbstractParameterMetaData {

    private final int count;

    HiveParameterMetaData(int count) {
        this.count = count;
    }

    @Override
    public int getParameterCount() throws SQLException {
        return count;
    }

    @Override
    public int isNullable(int param) throws SQLException {
        check(param);
        return parameterNullableUnknown;
    }

    @Override
    public boolean isSigned(int param) throws SQLException {
        check(param);
        return false;
    }

    @Override
    public int getPrecision(int param) throws SQLException {
        check(param);
        return 0;
    }

    @Override
    public int getScale(int param) throws SQLException {
        check(param);
        return 0;
    }

    @Override
    public int getParameterType(int param) throws SQLException {
        check(param);
        return Types.VARCHAR;
    }

    @Override
    public String getParameterTypeName(int param) throws SQLException {
        check(param);
        return "string";
    }

    @Override
    public String getParameterClassName(int param) throws SQLException {
        check(param);
        return String.class.getName();
    }

    @Override
    public int getParameterMode(int param) throws SQLException {
        check(param);
        return parameterModeIn;
    }

    private void check(int param) throws SQLException {
        if (param < 1 || param > count) {
            throw new HiveSQLException("parameter index " + param + " is out of range; the statement has " + count + " parameters", "07009", 0, null);
        }
    }
}
