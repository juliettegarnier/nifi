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

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

public class TestDatabaseAdapterDatabaseDialectService {

    @Test
    public void testGetArrayElementTypeNamePostgreSQL() {
        final DatabaseAdapterDatabaseDialectService dialectService = new DatabaseAdapterDatabaseDialectService("PostgreSQL");

        assertEquals(Optional.of("\"int4\""), dialectService.getArrayElementTypeName("_int4"));
    }

    @Test
    public void testGetArrayElementTypeNameGeneric() {
        final DatabaseAdapterDatabaseDialectService dialectService = new DatabaseAdapterDatabaseDialectService("Generic");

        assertEquals(Optional.empty(), dialectService.getArrayElementTypeName("_int4"));
    }
}
