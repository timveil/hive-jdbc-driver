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

package veil.hdp.hive.jdbc.security.http;


import org.apache.hc.client5.http.cookie.Cookie;
import org.apache.hc.client5.http.cookie.CookieStore;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.utils.Base64;
import org.apache.hc.core5.http.EntityDetails;
import org.apache.hc.core5.http.HttpException;
import org.apache.hc.core5.http.HttpRequest;
import org.apache.hc.core5.http.HttpRequestInterceptor;
import org.apache.hc.core5.http.protocol.HttpContext;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import veil.hdp.hive.jdbc.HiveDriverProperty;
import veil.hdp.hive.jdbc.security.KerberosService;
import veil.hdp.hive.jdbc.security.ServicePrincipal;
import veil.hdp.hive.jdbc.utils.PrincipalUtils;

import javax.security.auth.Subject;
import javax.security.auth.login.LoginException;
import java.io.IOException;
import java.security.PrivilegedActionException;
import java.security.PrivilegedExceptionAction;
import java.time.Instant;
import java.util.List;
import java.util.Properties;


public class KerberosRequestInterceptor implements HttpRequestInterceptor {

    private static final Logger log = LogManager.getLogger(KerberosRequestInterceptor.class);

    private static final Base64 BASE_64 = new Base64(0);

    private final Properties properties;
    private final CookieStore cookieStore;

    public KerberosRequestInterceptor(Properties properties, CookieStore cookieStore) {
        this.properties = properties;
        this.cookieStore = cookieStore;
    }

    @Override
    public void process(HttpRequest httpRequest, EntityDetails entityDetails, HttpContext httpContext) throws HttpException, IOException {

        boolean authenticate = true;

        if (cookieStore != null) {
            httpContext.setAttribute(HttpClientContext.COOKIE_STORE, cookieStore);

            String cookieName = HiveDriverProperty.HTTP_COOKIE_NAME.get(properties);

            List<Cookie> cookies = cookieStore.getCookies();

            if (cookies != null && !cookies.isEmpty()) {

                for (Cookie cookie : cookies) {
                    // the value is a credential, so it isn't logged
                    log.debug("cookie name [{}]", cookie.getName());

                    if (cookie.isExpired(Instant.now())) {
                        log.debug("cookie name [{}] has expired; skipping", cookie.getName());
                        continue;
                    }

                    if (cookie.isSecure() && !HiveDriverProperty.SSL_ENABLED.getBoolean(properties)) {
                        log.debug("cookie name [{}] is secure but SSL is not enabled; skipping", cookie.getName());
                        continue;
                    }

                    if (cookie.getName().equalsIgnoreCase(cookieName)) {

                        log.debug("retry cookie [{}] found in CookieStore therefore no need to authenticate again.", cookieName);

                        authenticate = false;
                        break;
                    }

                }
            }
        }

        log.debug("authenticate with kerberos and retrieve ticket [{}]", authenticate);

        if (authenticate) {

            try {

                Subject subject = KerberosService.getSubject(properties);

                String header = Subject.doAs(subject, (PrivilegedExceptionAction<String>) () -> {

                    ServicePrincipal servicePrincipal = PrincipalUtils.parseServicePrincipal(HiveDriverProperty.KERBEROS_SERVER_PRINCIPAL.get(properties), HiveDriverProperty.HOST_NAME.get(properties));

                    log.debug("service principal [{}]", servicePrincipal);

                    byte[] token = KerberosService.getToken(servicePrincipal);

                    return new String(BASE_64.encode(token));
                });

                httpRequest.addHeader("Authorization", "Negotiate " + header);
            } catch (LoginException | PrivilegedActionException e) {
                // sending the request without credentials would only hide this behind a 401
                throw new HttpException("Kerberos authentication failed: " + e.getMessage(), e);
            }
        }

    }

}
