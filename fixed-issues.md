# Apache Hive JDBC Issues This Driver Avoids

Open (or once open) tickets against the Apache Hive JDBC driver, and how this driver handles each.  Checked against Hive 4.2.1 with driver `1.1.1`.

| Ticket | Problem in the Apache driver | This driver |
| :--- | :--- | :--- |
| [HIVE-3175](https://issues.apache.org/jira/browse/HIVE-3175) | Result set metadata doesn't return table names | `getTableName` returns the column's table.  `getSchemaName` returns an empty string, because HiveServer2 doesn't send it. |
| [HIVE-5305](https://issues.apache.org/jira/browse/HIVE-5305) | A `ResultSet` isn't closed when its statement is closed, re-executed or moved to the next result | Closed in all three cases. |
| [HIVE-5434](https://issues.apache.org/jira/browse/HIVE-5434) | Properties passed separately from the URL are ignored | Properties and URL parameters are merged. |
| [HIVE-6050](https://issues.apache.org/jira/browse/HIVE-6050) | A newer driver can't connect to an older HiveServer2 | Retries with lower Thrift protocol versions until the server accepts one. |
| [HIVE-6720](https://issues.apache.org/jira/browse/HIVE-6720) | `DatabaseMetaData.getURL()` isn't implemented | Returns the connection URL. |
| [HIVE-8286](https://issues.apache.org/jira/browse/HIVE-8286) | The standalone jar is too large | About 12.8 MB, with no Hadoop or Hive dependencies (see the size chart in the [README](README.md)). |
| [HIVE-8480](https://issues.apache.org/jira/browse/HIVE-8480) | The driver should negotiate the protocol on its own | Same as HIVE-6050. |
| [HIVE-8676](https://issues.apache.org/jira/browse/HIVE-8676) | The driver depends on server-side classes | Depends only on the Thrift bindings generated from Hive's IDL. |
| [HIVE-9822](https://issues.apache.org/jira/browse/HIVE-9822) | There is no working `DataSource` | `HiveDataSource` is implemented and tested. |
| [HIVE-11626](https://issues.apache.org/jira/browse/HIVE-11626) | `getColumnName()` returns `table_name.column_name` | Returns the column name alone, with the table available from `getTableName`. |
| [HIVE-12031](https://issues.apache.org/jira/browse/HIVE-12031) | `PreparedStatement.setNull` throws "Method Not Supported" | Supported. |
| [HIVE-13359](https://issues.apache.org/jira/browse/HIVE-13359) | The standalone jar fails with `NoClassDefFoundError` for Hadoop's `Configuration` | Has no Hadoop dependency. |
| [HIVE-14684](https://issues.apache.org/jira/browse/HIVE-14684) | `ResultSetMetaData.isSigned` throws "Method not supported" | Implemented. |
| [HIVE-15540](https://issues.apache.org/jira/browse/HIVE-15540) | `getURL()` and `getUserName()` aren't implemented | Both return values.  Fixed in Apache Hive 4.1.0. |
| [HIVE-15545](https://issues.apache.org/jira/browse/HIVE-15545) | `DatabaseMetaData.getFunctions` aborts | Returns the server's functions. |
| [HIVE-15868](https://issues.apache.org/jira/browse/HIVE-15868) | A pre-authenticated Kerberos subject doesn't work | `krb5Mode=PREAUTH` connects as the subject of `Subject.doAs(...)`, and is tested.  Closed in Apache as "Not A Problem". |
| [HIVE-16089](https://issues.apache.org/jira/browse/HIVE-16089) | `trustStorePassword` is logged as part of the URL | Properties containing `password` are left out of the logged connection properties. |

Not addressed: [HIVE-15561](https://issues.apache.org/jira/browse/HIVE-15561), `getArray` for array columns.  It still throws `SQLFeatureNotSupportedException`; `getString` and `getObject` return the array as JSON text, such as `[1,2]`.
