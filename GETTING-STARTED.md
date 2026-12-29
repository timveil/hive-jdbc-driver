# Getting Started

To begin using, download the driver jar [here](https://github.com/timveil/hive-jdbc-driver/releases).  One jar handles every connection mechanism (`binary` and `http` transport, with or without Zookeeper discovery), chosen by URL properties.  The classname for the driver is `veil.hdp.hive.jdbc.HiveDriver`, and tools that use JDBC 4 service loading find it on their own.  The jar needs Java 17 or later.

The JDBC URL format differs from the Apache Hive version in the way it delimits properties.  For example the general format for connections strings is as follows:

```
// New URL format
jdbc:hive2://[host]:[port]/[database]?[key=value]&[key=value]
```

Please note the following:
* The `database` must follow `host` and `port` and start with a `/`.  It corresponds to [URI.getPath()](https://docs.oracle.com/javase/7/docs/api/java/net/URI.html#getPath()).
* Key/Value pairs follow the `database` name and begin with a `?`.  Additional Key/Value pairs are delimited by `&`.  Key/Value pairs correspond to [URI.getQuery()](https://docs.oracle.com/javase/7/docs/api/java/net/URI.html#getQuery()).

This approach is different from the Apache Hive version which generally uses the following format. 

```
// Apache Hive URL format
jdbc:hive2://[host]:[port]/[database];[key=value];[key=value]
```

Notice the exclusive use of `;` to separate the `database` from Key/Value pairs as well as additional Key/Value pairs.  This approach leads to rather complicated parsing logic without providing a clear benefit.  For more details on the Apache Hive format see [this](https://cwiki.apache.org/confluence/display/Hive/HiveServer2+Clients#HiveServer2Clients-ConnectionURLs).

## Example URLs
```
# simplest form
jdbc:hive2://somehost:10000/default
```

See [Examples](EXAMPLES.md) for `http`, Zookeeper discovery, Kerberos and `DataSource` examples.


