# Examples

Every connection uses the same driver class, `veil.hdp.hive.jdbc.HiveDriver`.  Properties follow the database name after a `?` and are separated by `&`.  See [Driver Properties](DRIVER-PROPERTIES.md) for every property and its default.

The binary, HTTP, Zookeeper and `DataSource` examples below are the ones the integration tests run against Hive 4.2.1 (see `test-cluster/`).  The Kerberos examples come from tests last run against kerberized HDP clusters in 2018; the test cluster has no KDC, so they are not tested today.

## Binary

```
# the default transport; database "default"
jdbc:hive2://somehost:10000/default
```

## HTTP

```
# hive.server2.transport.mode=http (or all, in Hive 4); the HTTP path defaults to cliservice
jdbc:hive2://somehost:10001/default?transportMode=http

# a different HTTP path
jdbc:hive2://somehost:10001/default?transportMode=http&httpEndpoint=gateway
```

## Zookeeper discovery

The host and port are Zookeeper's.  The driver picks one registered HiveServer2 at random and takes its host, port, transport and authentication settings from its registration.

```
jdbc:hive2://zkhost:2181/default?zkEnabled=true

# over http, when the server registers both (Hive 4's transport mode all)
jdbc:hive2://zkhost:2181/default?zkEnabled=true&transportMode=http

# HiveServer2 instances registered under a namespace other than hiveserver2
jdbc:hive2://zkhost:2181/default?zkEnabled=true&zkNamespace=hiveserver2-interactive
```

## Kerberos

These need a valid `krb5.conf` (for example `-Djava.security.krb5.conf=/etc/krb5.conf`).  The server principal can use `_HOST`, which the driver replaces with the host it connects to.

```
# use the ticket cache from kinit
jdbc:hive2://somehost:10000/default?authMode=KERBEROS&krb5Mode=OS&krb5ServerPrincipal=hive/_HOST@EXAMPLE.COM

# log in with the user and password connection properties
jdbc:hive2://somehost:10000/default?authMode=KERBEROS&krb5Mode=PASSWORD&krb5ServerPrincipal=hive/_HOST@EXAMPLE.COM

# log in from a keytab; the user property is the principal
jdbc:hive2://somehost:10000/default?authMode=KERBEROS&krb5Mode=KEYTAB&krb5ServerPrincipal=hive/_HOST@EXAMPLE.COM&krb5UserKeytab=/path/to/user.keytab

# HTTP transport with Kerberos
jdbc:hive2://somehost:10001/default?transportMode=http&authMode=KERBEROS&krb5Mode=PASSWORD&krb5ServerPrincipal=hive/_HOST@EXAMPLE.COM
```

With `krb5Mode=PREAUTH` the application logs in itself and opens the connection inside `Subject.doAs(...)`.

## Java

```java
try (Connection connection = DriverManager.getConnection("jdbc:hive2://somehost:10000/default", "hive", "");
     Statement statement = connection.createStatement();
     ResultSet rs = statement.executeQuery("SELECT col_string FROM data_type_test LIMIT 10")) {
    while (rs.next()) {
        System.out.println(rs.getString(1));
    }
}
```

## DataSource

```java
HiveDataSource dataSource = new HiveDataSource();
dataSource.setHost("somehost");
dataSource.setPort(10000);
dataSource.setDatabase("default");

// or, for HTTP transport
dataSource.setPort(10001);
dataSource.setTransportMode(TransportMode.http);

try (Connection connection = dataSource.getConnection()) {
    // ...
}
```
