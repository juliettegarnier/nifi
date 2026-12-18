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

import org.apache.nifi.serialization.record.Record;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Date;
import java.sql.Timestamp;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Validates elements of record array values before they are bound to SQL array columns
 */
public final class ArrayElementValidator {

    private static final Set<Class<?>> SUPPORTED_ARRAY_ELEMENT_TYPES = Set.of(
            String.class,
            Boolean.class,
            Character.class,
            Short.class,
            Integer.class,
            Long.class,
            BigInteger.class,
            Float.class,
            Double.class,
            BigDecimal.class,
            Date.class,
            Timestamp.class,
            UUID.class
    );

    private ArrayElementValidator() {
    }

    /**
     * Validate that all elements, including elements of nested arrays, have a supported type
     *
     * @param values Array values to be validated
     * @param columnName Name of the array column for error messages
     * @throws IllegalArgumentException when an element has an unsupported type
     */
    public static void validate(final Object[] values, final String columnName) {
        for (final Object value : values) {
            if (value == null) {
                continue;
            }
            if (value instanceof Byte || value instanceof byte[]) {
                throw new IllegalArgumentException("Array column [%s] contains binary data: binary arrays are not supported".formatted(columnName));
            }
            if (value instanceof Record || value instanceof Map) {
                throw new IllegalArgumentException("Array column [%s] contains a Record or Map element: arrays of records or maps are not supported".formatted(columnName));
            }
            if (value instanceof final Object[] nestedValues) {
                validate(nestedValues, columnName);
            } else if (!SUPPORTED_ARRAY_ELEMENT_TYPES.contains(value.getClass())) {
                throw new IllegalArgumentException("Array column [%s] contains unsupported element type [%s]".formatted(columnName, value.getClass().getName()));
            }
        }
    }
}
