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

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import veil.hdp.hive.jdbc.data.Row;

public class ResultSetIterator extends AbstractIterator<Row> {

    private static final Logger log = LogManager.getLogger(ResultSetIterator.class);

    private final FetchIterator fetchIterator;

    private FetchRowIterator fetchRowIterator;

    public ResultSetIterator(FetchIterator fetchIterator) {
        this.fetchIterator = fetchIterator;
    }

    @Override
    protected Row computeNext() {

        while (true) {

            if (fetchRowIterator == null) {
                if (!fetchIterator.hasNext()) {
                    return endOfData();
                }

                fetchRowIterator = new FetchRowIterator(fetchIterator.next());
            }

            if (fetchRowIterator.hasNext()) {
                return fetchRowIterator.next();
            }

            // a short page doesn't mean the end: HiveServer2 caps each page (hive.server2.thrift.resultset.max.fetch.size)
            // below a large fetch size, so only an empty page ends the results
            fetchRowIterator = null;
        }
    }
}
