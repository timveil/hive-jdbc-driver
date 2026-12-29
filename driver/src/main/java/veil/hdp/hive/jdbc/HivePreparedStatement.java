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
import veil.hdp.hive.jdbc.thrift.ThriftSession;

import java.io.IOException;
import java.io.Reader;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.sql.*;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

// Hive has no server-side prepared statements, so parameters are bound by writing them into the SQL as literals.
public class HivePreparedStatement extends AbstractPreparedStatement {

    private static final char PLACEHOLDER = '?';
    private static final char SINGLE_QUOTE = '\'';
    private static final char DOUBLE_QUOTE = '"';
    private static final char BACKTICK = '`';
    private static final char BACKSLASH = '\\';
    private static final String NULL_STRING = "NULL";

    private final String sql;

    // offsets of the ? placeholders that sit outside string literals and quoted identifiers
    private final List<Integer> placeholders;

    private final Map<Integer, String> parameterValues;


    private HivePreparedStatement(HiveConnection connection, ThriftSession thriftSession, int resultSetType, int resultSetConcurrency, int resultSetHoldability, String sql) {
        super(connection, thriftSession, resultSetType, resultSetConcurrency, resultSetHoldability);
        this.sql = sql;
        placeholders = findPlaceholders(sql);
        parameterValues = new HashMap<>();
    }

    public static PreparedStatementBuilder builder() {
        return new PreparedStatementBuilder();
    }

    @Override
    public void clearParameters() throws SQLException {
        parameterValues.clear();
    }

    @Override
    public ResultSet executeQuery() throws SQLException {
        return super.executeQuery(bindParameters());
    }

    @Override
    public int executeUpdate() throws SQLException {
        return super.executeUpdate(bindParameters());
    }

    @Override
    public boolean execute() throws SQLException {
        return super.execute(bindParameters());
    }

    @Override
    public void addBatch() throws SQLException {
        super.addBatch(bindParameters());
    }

    @Override
    public void addBatch(String sql) throws SQLException {
        throw new HiveSQLException("addBatch(String) can't be called on a PreparedStatement; set the parameters and call addBatch()");
    }

    // the columns aren't known until Hive runs the query, and the JDBC spec allows null for that case
    @Override
    public ResultSetMetaData getMetaData() throws SQLException {
        return null;
    }

    @Override
    public ParameterMetaData getParameterMetaData() throws SQLException {
        return new HiveParameterMetaData(placeholders.size());
    }

    @Override
    public void setByte(int parameterIndex, byte x) throws SQLException {
        bind(parameterIndex, Byte.toString(x));
    }

    @Override
    public void setShort(int parameterIndex, short x) throws SQLException {
        bind(parameterIndex, Short.toString(x));
    }

    @Override
    public void setInt(int parameterIndex, int x) throws SQLException {
        bind(parameterIndex, Integer.toString(x));
    }

    @Override
    public void setLong(int parameterIndex, long x) throws SQLException {
        bind(parameterIndex, Long.toString(x));
    }

    @Override
    public void setFloat(int parameterIndex, float x) throws SQLException {
        bind(parameterIndex, Float.toString(x));
    }

    @Override
    public void setDouble(int parameterIndex, double x) throws SQLException {
        bind(parameterIndex, Double.toString(x));
    }

    @Override
    public void setBoolean(int parameterIndex, boolean x) throws SQLException {
        bind(parameterIndex, Boolean.toString(x));
    }

    // the BD suffix makes Hive read the literal as a DECIMAL rather than a DOUBLE, so no precision is lost
    @Override
    public void setBigDecimal(int parameterIndex, BigDecimal x) throws SQLException {
        bind(parameterIndex, x == null ? null : x.toPlainString() + "BD");
    }

    @Override
    public void setString(int parameterIndex, String x) throws SQLException {
        bind(parameterIndex, x == null ? null : quote(x));
    }

    @Override
    public void setNString(int parameterIndex, String value) throws SQLException {
        setString(parameterIndex, value);
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader) throws SQLException {
        setString(parameterIndex, read(reader, Long.MAX_VALUE));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, int length) throws SQLException {
        setString(parameterIndex, read(reader, length));
    }

    @Override
    public void setCharacterStream(int parameterIndex, Reader reader, long length) throws SQLException {
        setString(parameterIndex, read(reader, length));
    }

    @Override
    public void setDate(int parameterIndex, Date x) throws SQLException {
        bind(parameterIndex, x == null ? null : quote(x.toString()));
    }

    @Override
    public void setTime(int parameterIndex, Time x) throws SQLException {
        bind(parameterIndex, x == null ? null : quote(x.toString()));
    }

    @Override
    public void setTimestamp(int parameterIndex, Timestamp x) throws SQLException {
        bind(parameterIndex, x == null ? null : quote(x.toString()));
    }

    @Override
    public void setNull(int parameterIndex, int sqlType) throws SQLException {
        bind(parameterIndex, null);
    }

    @Override
    public void setNull(int parameterIndex, int sqlType, String typeName) throws SQLException {
        bind(parameterIndex, null);
    }

    @Override
    public void setObject(int parameterIndex, Object x) throws SQLException {
        if (x == null) {
            bind(parameterIndex, null);
        } else if (x instanceof String value) {
            setString(parameterIndex, value);
        } else if (x instanceof Character value) {
            setString(parameterIndex, value.toString());
        } else if (x instanceof BigDecimal value) {
            setBigDecimal(parameterIndex, value);
        } else if (x instanceof Byte || x instanceof Short || x instanceof Integer || x instanceof Long || x instanceof BigInteger
                || x instanceof Float || x instanceof Double || x instanceof Boolean) {
            bind(parameterIndex, x.toString());
        } else if (x instanceof Date value) {
            setDate(parameterIndex, value);
        } else if (x instanceof Time value) {
            setTime(parameterIndex, value);
        } else if (x instanceof Timestamp value) {
            setTimestamp(parameterIndex, value);
        } else if (x instanceof LocalDate value) {
            setDate(parameterIndex, Date.valueOf(value));
        } else if (x instanceof LocalDateTime value) {
            setTimestamp(parameterIndex, Timestamp.valueOf(value));
        } else if (x instanceof LocalTime value) {
            setTime(parameterIndex, Time.valueOf(value));
        } else {
            throw new SQLFeatureNotSupportedException("can't bind a parameter of type " + x.getClass().getName());
        }
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType) throws SQLException {
        switch (targetSqlType) {
            case Types.CHAR, Types.VARCHAR, Types.LONGVARCHAR, Types.NCHAR, Types.NVARCHAR, Types.LONGNVARCHAR ->
                    setString(parameterIndex, x == null ? null : x.toString());
            default -> setObject(parameterIndex, x);
        }
    }

    @Override
    public void setObject(int parameterIndex, Object x, int targetSqlType, int scaleOrLength) throws SQLException {
        if ((targetSqlType == Types.DECIMAL || targetSqlType == Types.NUMERIC) && x instanceof BigDecimal value) {
            setBigDecimal(parameterIndex, value.setScale(scaleOrLength, RoundingMode.HALF_UP));
        } else {
            setObject(parameterIndex, x, targetSqlType);
        }
    }

    private void bind(int parameterIndex, String literal) throws SQLException {
        if (parameterIndex < 1 || parameterIndex > placeholders.size()) {
            throw new HiveSQLException("parameter index " + parameterIndex + " is out of range; the statement has " + placeholders.size() + " parameters", "07009", 0, null);
        }

        parameterValues.put(parameterIndex, literal == null ? NULL_STRING : literal);
    }

    // Hive string literals use backslash escapes, so backslashes are escaped before the quotes they could unescape
    private static String quote(String value) {
        String escaped = StringUtils.replace(value, String.valueOf(BACKSLASH), String.valueOf(BACKSLASH) + BACKSLASH);
        escaped = StringUtils.replace(escaped, String.valueOf(SINGLE_QUOTE), String.valueOf(BACKSLASH) + SINGLE_QUOTE);
        return SINGLE_QUOTE + escaped + SINGLE_QUOTE;
    }

    private static String read(Reader reader, long length) throws SQLException {
        if (reader == null) {
            return null;
        }

        StringBuilder builder = new StringBuilder();
        char[] buffer = new char[8192];

        try {
            int count;
            while (builder.length() < length && (count = reader.read(buffer, 0, (int) Math.min(buffer.length, length - builder.length()))) != -1) {
                builder.append(buffer, 0, count);
            }
        } catch (IOException e) {
            throw new HiveSQLException("failed to read the parameter's character stream", e);
        }

        return builder.toString();
    }

    private static List<Integer> findPlaceholders(String sql) {
        List<Integer> positions = new ArrayList<>();

        if (sql == null) {
            return positions;
        }

        char quote = 0;

        for (int i = 0; i < sql.length(); i++) {
            char current = sql.charAt(i);

            if (quote != 0) {
                if (current == BACKSLASH && quote != BACKTICK) {
                    i++;
                } else if (current == quote) {
                    quote = 0;
                }
            } else if (current == SINGLE_QUOTE || current == DOUBLE_QUOTE || current == BACKTICK) {
                quote = current;
            } else if (current == PLACEHOLDER) {
                positions.add(i);
            }
        }

        return positions;
    }

    private String bindParameters() throws SQLException {
        StringBuilder builder = new StringBuilder(sql.length());
        int start = 0;

        for (int index = 1; index <= placeholders.size(); index++) {
            String value = parameterValues.get(index);

            if (value == null) {
                throw new HiveSQLException("parameter " + index + " is not set", "07001", 0, null);
            }

            int position = placeholders.get(index - 1);
            builder.append(sql, start, position).append(value);
            start = position + 1;
        }

        return builder.append(sql, start, sql.length()).toString();
    }

    public static class PreparedStatementBuilder extends HiveStatementBuilder {

        private String sql;

        private PreparedStatementBuilder() {
        }

        PreparedStatementBuilder sql(String sql) {
            this.sql = sql;
            return this;
        }

        @Override
        PreparedStatementBuilder connection(HiveConnection connection) {
            super.connection = connection;
            return this;
        }

        @Override
        PreparedStatementBuilder session(ThriftSession thriftSession) {
            super.thriftSession = thriftSession;
            return this;
        }

        @Override
        PreparedStatementBuilder type(int resultSetType) {
            super.resultSetType = resultSetType;
            return this;
        }

        @Override
        PreparedStatementBuilder concurrency(int resultSetConcurrency) {
            super.resultSetConcurrency = resultSetConcurrency;
            return this;
        }

        @Override
        PreparedStatementBuilder holdability(int resultSetHoldability) {
            super.resultSetHoldability = resultSetHoldability;
            return this;
        }

        public HivePreparedStatement build() {
            return new HivePreparedStatement(connection, thriftSession, resultSetType, resultSetConcurrency, resultSetHoldability, StringUtils.trim(sql));
        }
    }
}
