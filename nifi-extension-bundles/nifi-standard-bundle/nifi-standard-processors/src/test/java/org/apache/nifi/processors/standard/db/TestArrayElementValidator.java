/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.nifi.processors.standard.db;

import org.apache.nifi.serialization.SimpleRecordSchema;
import org.apache.nifi.serialization.record.MapRecord;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class TestArrayElementValidator {

    private static final String COLUMN_NAME = "values";

    @Test
    public void testSupportedElementTypes() {
        final Object[] values = {
                "text", true, 'c', (short) 1, 1, 1L, BigInteger.ONE, 1.5F, 1.5D, BigDecimal.ONE,
                Date.valueOf("2026-01-02"), new Timestamp(0), UUID.randomUUID()
        };

        assertDoesNotThrow(() -> ArrayElementValidator.validate(values, COLUMN_NAME));
    }

    @Test
    public void testNullElements() {
        assertDoesNotThrow(() -> ArrayElementValidator.validate(new Object[] {1, null, 3}, COLUMN_NAME));
    }

    @Test
    public void testEmptyArray() {
        assertDoesNotThrow(() -> ArrayElementValidator.validate(new Object[0], COLUMN_NAME));
    }

    @Test
    public void testNestedArray() {
        final Object[] values = {new Object[] {1, 2}, new Object[] {3, 4}};

        assertDoesNotThrow(() -> ArrayElementValidator.validate(values, COLUMN_NAME));
    }

    @Test
    public void testByteElement() {
        assertRejected(new Object[] {(byte) 1}, "binary data");
    }

    @Test
    public void testNestedByteArray() {
        assertRejected(new Object[] {new Object[] {(byte) 104, (byte) 105}}, "binary data");
    }

    @Test
    public void testPrimitiveByteArrayElement() {
        assertRejected(new Object[] {new byte[] {1, 2}}, "binary data");
    }

    @Test
    public void testRecordElement() {
        final MapRecord record = new MapRecord(new SimpleRecordSchema(Collections.emptyList()), Collections.emptyMap());

        assertRejected(new Object[] {record}, "Record or Map");
    }

    @Test
    public void testMapElement() {
        assertRejected(new Object[] {Map.of("key", "value")}, "Record or Map");
    }

    @Test
    public void testNestedRecordElement() {
        assertRejected(new Object[] {new Object[] {Map.of("key", "value")}}, "Record or Map");
    }

    @Test
    public void testTimeElement() {
        assertRejected(new Object[] {new Time(0)}, Time.class.getName());
    }

    @Test
    public void testUnsupportedElement() {
        assertRejected(new Object[] {LocalDate.of(2026, 1, 2)}, LocalDate.class.getName());
    }

    @Test
    public void testListElement() {
        assertRejected(new Object[] {List.of(1, 2)}, "unsupported element type");
    }

    private void assertRejected(final Object[] values, final String expectedMessagePart) {
        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class, () -> ArrayElementValidator.validate(values, COLUMN_NAME));
        assertTrue(exception.getMessage().contains(COLUMN_NAME), exception.getMessage());
        assertTrue(exception.getMessage().contains(expectedMessagePart), exception.getMessage());
    }
}
