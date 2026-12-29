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


import org.apache.commons.lang3.RegExUtils;
import org.apache.commons.lang3.StringUtils;
import veil.hdp.hive.jdbc.HiveSQLException;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public final class HiveExceptionUtils {

    private HiveExceptionUtils() {
    }

    public static Throwable toStackTrace(List<String> details) {

        List<ExceptionDetails> list = new ArrayList<>();

        for (String detail : details) {

            // this is a result of the grotesque HiveSQLException.enroll; first line of stack starts with * and ends with XX:XX
            if (detail.startsWith("*")) {

                detail = StringUtils.stripStart(detail, "*");
                detail = RegExUtils.removePattern(detail, ":[0-9]+:[0-9]+$");

                int firstColon = detail.indexOf(':');
                String exceptionClass = detail.substring(0, firstColon);
                String exceptionMessage = detail.substring(firstColon + 1);

                list.add(new ExceptionDetails(exceptionClass, exceptionMessage));

            } else {
                // a stack frame is class:method:file:line. Hive 4 hides server stacks by default and sends a
                // single plain message instead, which has no exception to attach to.
                String[] lineItems = detail.split(":", -1);

                if (list.isEmpty() || lineItems.length != 4 || !StringUtils.isNumeric(lineItems[3])) {
                    continue;
                }

                list.get(list.size() - 1).add(new StackTraceElement(lineItems[0], lineItems[1], lineItems[2], Integer.parseInt(lineItems[3])));
            }

        }

        Throwable throwable = null;

        Collections.reverse(list);

        for (ExceptionDetails exd : list) {
            if (throwable == null) {
                throwable = exd.build(null);
            } else {
                throwable = exd.build(throwable);
            }
        }

        return throwable;
    }

    private static Throwable newInstance(String className, String message, Throwable cause) {
        try {
            // the class name comes from the server, so load it without initializing it and only build Throwables
            Class<?> type = Class.forName(className, false, HiveExceptionUtils.class.getClassLoader());
            if (Throwable.class.isAssignableFrom(type)) {
                return (Throwable) type.getConstructor(String.class, Throwable.class).newInstance(message, cause);
            }
        } catch (ReflectiveOperationException | LinkageError e) {
            // not a usable exception class on this side; fall back to a generic one below
        }
        return new HiveSQLException(MessageFormat.format("Original Exception Class [{0}], Original Exception Message [{1}]", className, message), cause);
    }

    private static class ExceptionDetails {
        private final String exceptionClass;
        private final String exceptionMessage;
        private final List<StackTraceElement> stackTraceElements;

        ExceptionDetails(String exceptionClass, String exceptionMessage) {
            this.exceptionClass = exceptionClass;
            this.exceptionMessage = exceptionMessage;
            this.stackTraceElements = new ArrayList<>();
        }

        void add(StackTraceElement element) {
            stackTraceElements.add(element);
        }

        Throwable build(Throwable cause) {

            Throwable throwable = newInstance(exceptionClass, exceptionMessage, cause);
            throwable.setStackTrace(stackTraceElements.toArray(new StackTraceElement[0]));

            return throwable;
        }
    }
}
