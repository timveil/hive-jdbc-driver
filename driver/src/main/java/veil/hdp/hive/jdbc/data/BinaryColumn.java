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

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

public class BinaryColumn extends AbstractColumn<byte[]> {

    // the buffer Thrift reads into can be a slice of the whole response frame, so only its remaining bytes belong to the value
    BinaryColumn(ByteBuffer value) {
        super(value == null ? null : toBytes(value));
    }

    private static byte[] toBytes(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return bytes;
    }

    @Override
    public String asString() {
        if (value != null) {
            return new String(value, StandardCharsets.UTF_8);
        }

        return null;
    }

    @Override
    public byte[] asByteArray() {
        return value;
    }

    @Override
    public InputStream asInputStream() {
        if (value != null) {
            return new ByteArrayInputStream(value);
        }

        return null;
    }
}
