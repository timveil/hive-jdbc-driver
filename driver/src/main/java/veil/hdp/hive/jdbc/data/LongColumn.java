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

package veil.hdp.hive.jdbc.data;

public class LongColumn extends AbstractColumn<Long> {
            /*
    resist temptation to convert long to timestamp/date/time.  java.sql.date does not need/want time and doesn't fit spec
    furthermore, time as long assumes timezone as GMT and can cause unexpected results.
    for hive always use string representation and static helpers on java.sql.Date to construct
     */


    LongColumn(Long value) {
        super(value);
    }


    @Override
    public Long asLong() {
        return value;
    }

    @Override
    public Boolean asBoolean() {
        if (value != null) {
            return value == 1;
        }

        return null;
    }


    @Override
    public String asString() {
        return value != null ? value.toString() : null;
    }


    @Override
    public Float asFloat() {
        return value != null ? value.floatValue() : null;
    }


    @Override
    public Integer asInt() {
        log.warn("may lose precision going from {} to {}; value [{}]", Float.class, Integer.class, value);

        return value != null ? value.intValue() : null;

    }

    @Override
    public Double asDouble() {
        return value != null ? value.doubleValue() : null;
    }

    @Override
    public Short asShort() {
        log.warn("may lose precision going from {} to {}; value [{}]", Float.class, Short.class, value);

        return value != null ? value.shortValue() : null;
    }


    @Override
    public Byte asByte() {
        log.warn("may lose precision going from {} to {}; value [{}]", Float.class, Byte.class, value);

        return value != null ? value.byteValue() : null;
    }
}
