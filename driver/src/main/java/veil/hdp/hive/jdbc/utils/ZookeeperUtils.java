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

package veil.hdp.hive.jdbc.utils;


import org.apache.commons.lang3.StringUtils;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooKeeper;
import veil.hdp.hive.jdbc.HiveDriverProperty;
import veil.hdp.hive.jdbc.HiveException;
import veil.hdp.hive.jdbc.TransportMode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

final class ZookeeperUtils {

    private static final Logger log = LogManager.getLogger(ZookeeperUtils.class);
    // the defaults Curator used before it was removed
    private static final int CONNECTION_TIMEOUT_MS = 15_000;
    private static final int SESSION_TIMEOUT_MS = 60_000;

    private ZookeeperUtils() {
    }


    static void loadPropertiesFromZookeeper(String authority, Properties properties) {

        String zooKeeperNamespace = HiveDriverProperty.ZOOKEEPER_DISCOVERY_NAMESPACE.get(properties);
        int retry = HiveDriverProperty.ZOOKEEPER_DISCOVERY_RETRY.getInt(properties);

        /*

          example string returned from zookeeper

          hive.server2.authentication=NONE;hive.server2.transport.mode=binary;hive.server2.thrift.sasl.qop=auth;hive.server2.thrift.bind.host=hive-large.hdp.local;hive.server2.thrift.port=10000;hive.server2.use.SSL=false

          hive.server2.authentication=NONE
          hive.server2.transport.mode=binary
          hive.server2.thrift.sasl.qop=auth
          hive.server2.thrift.bind.host=hive-large.hdp.local
          hive.server2.thrift.port=10000
          hive.server2.use.SSL=false

          todo: hive.server2.thrift.http.path
          todo: hive.server2.authentication.kerberos.principal
            current code doesn't like _HOST returned by server
         */


        Random random = new Random();

        try {
            String hostData = readRandomServer(authority, '/' + zooKeeperNamespace, retry, random);

            Map<String, String> config = DriverUtils.splitKeyValues(hostData, ";");

            for (Entry<String, String> entry : config.entrySet()) {
                String value = StringUtils.trimToNull(entry.getValue());

                if (value != null) {

                    String key = entry.getKey();

                    HiveDriverProperty hiveDriverProperty = HiveDriverProperty.forAlias(key);

                    // Hive 4 can serve binary and http at once ("all"); then the transport the client asked for stands
                    if (hiveDriverProperty == HiveDriverProperty.TRANSPORT_MODE && "all".equalsIgnoreCase(value)) {
                        log.debug("server offers every transport mode; keeping [{}]", hiveDriverProperty.get(properties));
                        continue;
                    }

                    if (hiveDriverProperty != null) {

                        String originalValue = hiveDriverProperty.get(properties);

                        if (!value.equals(originalValue)) {

                            log.debug("updating existing property [{}] from zookeeper:  Old value [{}], New value [{}].  hive configuration parameter [{}].", hiveDriverProperty.getKey(), originalValue, value, key);

                            hiveDriverProperty.set(properties, value);
                        }
                    } else {
                        // server-side settings the driver has no use for, such as hive.server2.instance.uri.
                        // Passing them on made Hive 4 reject the session, since they can't be set per session.
                        log.debug("ignoring zookeeper property [{}] with value [{}]", key, value);
                    }
                }
            }

            // hive.server2.thrift.port above is the binary port; an http connection needs the registered http port
            String httpPort = StringUtils.trimToNull(config.get("hive.server2.thrift.http.port"));

            if (httpPort != null && TransportMode.http.name().equalsIgnoreCase(HiveDriverProperty.TRANSPORT_MODE.get(properties))) {
                log.debug("using http port [{}] from zookeeper", httpPort);
                HiveDriverProperty.PORT_NUMBER.set(properties, httpPort);
            }


        } catch (Exception e) {
            throw new HiveException(e);
        }
    }

    // reads the registration of one HiveServer2 instance, chosen at random, trying once more after retrySleepMs
    private static String readRandomServer(String authority, String namespacePath, int retrySleepMs, Random random) throws Exception {
        try {
            return readRandomServer(authority, namespacePath, random);
        } catch (KeeperException.ConnectionLossException | KeeperException.SessionExpiredException | IOException e) {
            log.debug("zookeeper read failed; retrying once after [{}] ms", retrySleepMs, e);
            Thread.sleep(retrySleepMs);
            return readRandomServer(authority, namespacePath, random);
        }
    }

    private static String readRandomServer(String authority, String namespacePath, Random random) throws Exception {
        CountDownLatch connected = new CountDownLatch(1);

        ZooKeeper zooKeeper = new ZooKeeper(authority, SESSION_TIMEOUT_MS, event -> {
            if (event.getState() == KeeperState.SyncConnected) {
                connected.countDown();
            }
        });

        try {
            if (!connected.await(CONNECTION_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                throw new IOException("could not connect to zookeeper [" + authority + "] within " + CONNECTION_TIMEOUT_MS + " ms");
            }

            List<String> hosts = zooKeeper.getChildren(namespacePath, false);

            if (hosts.isEmpty()) {
                throw new IllegalStateException("no HiveServer2 instances are registered under zookeeper path [" + namespacePath + "]");
            }

            String randomHost = hosts.get(random.nextInt(hosts.size()));

            return new String(zooKeeper.getData(namespacePath + '/' + randomHost, false, null), StandardCharsets.UTF_8);
        } finally {
            zooKeeper.close();
        }
    }

}
