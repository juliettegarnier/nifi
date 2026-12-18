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

package org.apache.nifi.processors.standard;

import org.apache.nifi.dbcp.DBCPConnectionPool;
import org.apache.nifi.dbcp.utils.DBCPProperties;
import org.apache.nifi.json.JsonTreeReader;
import org.apache.nifi.reporting.InitializationException;
import org.apache.nifi.schema.access.SchemaAccessUtils;
import org.apache.nifi.serialization.DateTimeUtils;
import org.apache.nifi.util.TestRunner;
import org.apache.nifi.util.TestRunners;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Connection;
import java.sql.Date;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.Month;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@SuppressWarnings("resource")
public class PutDatabaseRecordIT {

    private static final long MILLIS_TIMESTAMP_LONG = 1707238288351L;
    private static final long MICROS_TIMESTAMP_LONG = 1707238288351567L;
    private static final String MICROS_TIMESTAMP_FORMATTED = "2024-02-06 11:51:28.351567";
    private static final double MICROS_TIMESTAMP_DOUBLE = (MICROS_TIMESTAMP_LONG) / 1000000D;
    private static final long NANOS_AFTER_SECOND = 351567000L;
    private static final Instant INSTANT_MICROS_PRECISION = Instant.ofEpochMilli(MILLIS_TIMESTAMP_LONG).plusNanos(NANOS_AFTER_SECOND).minusMillis(MILLIS_TIMESTAMP_LONG % 1000);

    private static final String SIMPLE_INPUT_RECORD = """
            {
              "name": "John Doe",
              "age": 50,
              "favorite_color": "blue"
            }
            """;

    private static final String FAVORITE_COLOR_FIELD = "favorite_color";
    private static final String FAVORITE_COLOR = "blue";

    private static PostgreSQLContainer postgres;
    private TestRunner runner;

    @BeforeAll
    public static void startPostgres() {
        postgres = new PostgreSQLContainer("postgres:18.0").withInitScript("PutDatabaseRecordIT/create-person-table.sql");
        postgres.start();
    }

    @AfterAll
    public static void cleanup() {
        if (postgres != null) {
            postgres.close();
            postgres = null;
        }
    }

    @BeforeEach
    public void setup() throws InitializationException, SQLException {
        truncateTable();

        runner = TestRunners.newTestRunner(PutDatabaseRecord.class);
        final DBCPConnectionPool connectionPool = new DBCPConnectionPool();
        runner.addControllerService("connectionPool", connectionPool);
        runner.setProperty(connectionPool, DBCPProperties.DATABASE_URL, postgres.getJdbcUrl());
        runner.setProperty(connectionPool, DBCPProperties.DB_USER, postgres.getUsername());
        runner.setProperty(connectionPool, DBCPProperties.DB_PASSWORD, postgres.getPassword());
        runner.setProperty(connectionPool, DBCPProperties.DB_DRIVERNAME, postgres.getDriverClassName());
        runner.enableControllerService(connectionPool);

        final JsonTreeReader jsonReader = new JsonTreeReader();
        runner.addControllerService("json-reader", jsonReader);
        runner.setProperty(jsonReader, DateTimeUtils.DATE_FORMAT, "yyyy-MM-dd");
        runner.setProperty(jsonReader, DateTimeUtils.TIMESTAMP_FORMAT, "yyyy-MM-dd HH:mm:ss.SSSSSS");
        runner.enableControllerService(jsonReader);

        runner.setProperty(PutDatabaseRecord.RECORD_READER_FACTORY, "json-reader");
        runner.setProperty(PutDatabaseRecord.DBCP_SERVICE, "connectionPool");

        runner.setProperty(PutDatabaseRecord.TABLE_NAME, "person");
        runner.setProperty(PutDatabaseRecord.DB_TYPE, "PostgreSQL");
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "INSERT");
    }

    @Test
    public void testSimplePut() throws SQLException {
        runner.enqueue(SIMPLE_INPUT_RECORD);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertEquals(FAVORITE_COLOR, results.get(FAVORITE_COLOR_FIELD));
    }

    @Test
    public void testUpsert() throws SQLException {
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "UPSERT");

        runner.enqueue(SIMPLE_INPUT_RECORD);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertEquals(FAVORITE_COLOR, results.get(FAVORITE_COLOR_FIELD));
    }

    @Test
    public void testInsertIgnore() throws SQLException {
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "INSERT_IGNORE");

        runner.enqueue(SIMPLE_INPUT_RECORD);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertEquals(FAVORITE_COLOR, results.get(FAVORITE_COLOR_FIELD));
    }

    @Test
    public void testWithDate() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "dob": "1975-01-01"
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        final Date dob = (Date) results.get("dob");
        assertEquals(1975, dob.toLocalDate().getYear());
        assertEquals(Month.JANUARY, dob.toLocalDate().getMonth());
        assertEquals(1, dob.toLocalDate().getDayOfMonth());
    }

    @Test
    public void testWithTimestampUsingMillis() throws SQLException {
        runner.enqueue(createJson(MILLIS_TIMESTAMP_LONG));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertEquals(new Timestamp(MILLIS_TIMESTAMP_LONG), results.get("lasttransactiontime"));
    }

    @Test
    public void testWithTimestampUsingMillisAsString() throws SQLException {
        runner.enqueue(createJson(MILLIS_TIMESTAMP_LONG));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertEquals(new Timestamp(MILLIS_TIMESTAMP_LONG), results.get("lasttransactiontime"));
    }

    @Test
    public void testWithStringTimestampUsingMicros() throws SQLException {
        runner.enqueue(createJson(MICROS_TIMESTAMP_FORMATTED));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        final Timestamp lastTransactionTime = (Timestamp) results.get("lasttransactiontime");
        final LocalDateTime transactionLocalTime = lastTransactionTime.toLocalDateTime();
        assertEquals(2024, transactionLocalTime.getYear());
        assertEquals(Month.FEBRUARY, transactionLocalTime.getMonth());
        assertEquals(6, transactionLocalTime.getDayOfMonth());
        assertEquals(11, transactionLocalTime.getHour());
        assertEquals(51, transactionLocalTime.getMinute());
        assertEquals(28, transactionLocalTime.getSecond());
        assertEquals(351567000, transactionLocalTime.getNano());
    }

    @Test
    public void testWithNumericTimestampUsingMicros() throws SQLException {
        runner.enqueue(createJson(MICROS_TIMESTAMP_LONG));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        final Timestamp lastTransactionTime = (Timestamp) results.get("lasttransactiontime");
        assertEquals(INSTANT_MICROS_PRECISION, lastTransactionTime.toInstant());
    }

    @Test
    public void testWithDecimalTimestampUsingMicros() throws SQLException {
        runner.enqueue(createJson(Double.toString(MICROS_TIMESTAMP_DOUBLE)));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        final Timestamp lastTransactionTime = (Timestamp) results.get("lasttransactiontime");
        assertEquals(INSTANT_MICROS_PRECISION, lastTransactionTime.toInstant());
    }

    @Test
    public void testWithDecimalTimestampUsingMicrosAsString() throws SQLException {
        runner.enqueue(createJson(Double.toString(MICROS_TIMESTAMP_DOUBLE)));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        final Timestamp lastTransactionTime = (Timestamp) results.get("lasttransactiontime");
        assertEquals(INSTANT_MICROS_PRECISION, lastTransactionTime.toInstant());
    }

    @Test
    public void testWithIntegerArray() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": [1, 2, 3]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Integer[] {1, 2, 3}, (Integer[]) results.get("scores"));
    }

    @Test
    public void testWithArrayElementTypes() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "tags": ["first", "second"],
              "amounts": [1.5, -2.25, 1.0E10],
              "ids": ["0f8fad5b-d9cb-469f-a165-70867728950e"],
              "flags": [true, false, null],
              "counts": [9223372036854775807, -1],
              "dates": ["2026-01-02", "2026-12-31"],
              "statuses": ["active", "inactive"],
              "times": ["2024-02-06T11:51:28.351Z"]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new String[] {"first", "second"}, (String[]) results.get("tags"));

        final String[] amounts = Arrays.stream((BigDecimal[]) results.get("amounts"))
                .map(amount -> amount.stripTrailingZeros().toPlainString())
                .toArray(String[]::new);
        assertArrayEquals(new String[] {"1.5", "-2.25", "10000000000"}, amounts);

        assertArrayEquals(new UUID[] {UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e")}, (UUID[]) results.get("ids"));
        assertArrayEquals(new Boolean[] {true, false, null}, (Boolean[]) results.get("flags"));
        assertArrayEquals(new Long[] {Long.MAX_VALUE, -1L}, (Long[]) results.get("counts"));

        final Timestamp[] times = (Timestamp[]) results.get("times");
        assertEquals(Instant.parse("2024-02-06T11:51:28.351Z"), times[0].toInstant());

        assertEquals("2026-01-02,2026-12-31", queryValue("SELECT array_to_string(dates, ',') FROM person"));
        assertEquals("active,inactive", queryValue("SELECT array_to_string(statuses, ',') FROM person"));
    }

    @Test
    public void testWithArrayContainingNull() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": [1, null, 3]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Integer[] {1, null, 3}, (Integer[]) results.get("scores"));
    }

    @Test
    public void testWithEmptyArray() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": []
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Integer[] {}, (Integer[]) results.get("scores"));
    }

    @Test
    public void testWithNullArray() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": null
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertNull(results.get("scores"));
    }

    @Test
    public void testUpdateWithIntegerArray() throws SQLException {
        executeSql("INSERT INTO person (name, age, scores) VALUES ('John Doe', 50, ARRAY[1, 2, 3])");
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "UPDATE");

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": [4, 5]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Integer[] {4, 5}, (Integer[]) results.get("scores"));
    }

    @Test
    public void testDeleteWithIntegerArray() throws SQLException {
        executeSql("INSERT INTO person (name, age, scores) VALUES ('John Doe', 50, ARRAY[1, 2, 3])");
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "DELETE");

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": [1, 2, 3]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        assertEquals(0L, queryValue("SELECT COUNT(*) FROM person"));
    }

    @Test
    public void testDeleteWithNullArray() throws SQLException {
        executeSql("INSERT INTO person (name, age, scores) VALUES ('John Doe', 50, NULL)");
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "DELETE");

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": null
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        assertEquals(0L, queryValue("SELECT COUNT(*) FROM person"));
    }

    @Test
    public void testWithNestedIntegerArray() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": [[1, 2], [3, 4]]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Integer[][] {{1, 2}, {3, 4}}, (Integer[][]) results.get("scores"));
    }

    @Test
    public void testWithTimestampArrayFromSchema() throws SQLException, InitializationException {
        useSchema(createPersonSchema("times", """
            {"type": "long", "logicalType": "timestamp-millis"}"""));

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "times": [%d]
            }
            """.formatted(MILLIS_TIMESTAMP_LONG));
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        final Timestamp[] times = (Timestamp[]) results.get("times");
        assertEquals(Instant.ofEpochMilli(MILLIS_TIMESTAMP_LONG), times[0].toInstant());
    }

    @Test
    public void testWithByteaArray() throws InitializationException {
        useSchema(createPersonSchema("blobs", "\"bytes\""));

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "blobs": [[104, 105], [106, 107]]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_FAILURE, 1);
    }

    @Test
    public void testWithTextArraySpecialCharacters() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "tags": ["a,b", "say \\"hi\\"", "{x}", "back\\\\slash", "NULL", "", "Grüße 😀"]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new String[] {"a,b", "say \"hi\"", "{x}", "back\\slash", "NULL", "", "Grüße 😀"}, (String[]) results.get("tags"));
    }

    @Test
    public void testWithMultipleRecordsWithArrays() throws SQLException {
        runner.enqueue("""
            [
              {"name": "Alice", "age": 30, "scores": [1]},
              {"name": "Bob", "age": 40, "scores": [2, 3]},
              {"name": "Carol", "age": 50, "scores": []}
            ]
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        assertArrayEquals(new Integer[] {1}, (Integer[]) queryValue("SELECT scores FROM person WHERE name = 'Alice'"));
        assertArrayEquals(new Integer[] {2, 3}, (Integer[]) queryValue("SELECT scores FROM person WHERE name = 'Bob'"));
        assertArrayEquals(new Integer[] {}, (Integer[]) queryValue("SELECT scores FROM person WHERE name = 'Carol'"));
    }

    @Test
    public void testUpsertWithIntegerArray() throws SQLException {
        executeSql("INSERT INTO person (name, age, scores) VALUES ('John Doe', 50, ARRAY[1, 2, 3])");
        runner.setProperty(PutDatabaseRecord.STATEMENT_TYPE, "UPSERT");

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": [4, 5]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Integer[] {4, 5}, (Integer[]) results.get("scores"));
    }

    @Test
    public void testWithInvalidArrayElement() {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": ["abc"]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_FAILURE, 1);
    }

    @Test
    public void testWithArrayOfRecords() {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "tags": [{"key": "value"}]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_FAILURE, 1);
    }

    private static Connection getConnection() throws SQLException {
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private static void executeSql(final String sql) throws SQLException {
        try (final Connection connection = getConnection();
             final PreparedStatement preparedStatement = connection.prepareStatement(sql)) {
            preparedStatement.execute();
        }
    }

    private static Object queryValue(final String sql) throws SQLException {
        try (final Connection connection = getConnection();
             final PreparedStatement preparedStatement = connection.prepareStatement(sql);
             final ResultSet resultSet = preparedStatement.executeQuery()) {
            if (!resultSet.next()) {
                return null;
            }
            final Object value = resultSet.getObject(1);
            return value instanceof final Array sqlArray ? sqlArray.getArray() : value;
        }
    }

    private void useSchema(final String avroSchema) throws InitializationException {
        final JsonTreeReader schemaReader = new JsonTreeReader();
        runner.addControllerService("json-schema-reader", schemaReader);
        runner.setProperty(schemaReader, SchemaAccessUtils.SCHEMA_ACCESS_STRATEGY, SchemaAccessUtils.SCHEMA_TEXT_PROPERTY);
        runner.setProperty(schemaReader, SchemaAccessUtils.SCHEMA_TEXT, avroSchema);
        runner.enableControllerService(schemaReader);
        runner.setProperty(PutDatabaseRecord.RECORD_READER_FACTORY, "json-schema-reader");
    }

    private static String createPersonSchema(final String arrayFieldName, final String itemType) {
        return """
            {
              "type": "record",
              "name": "person",
              "fields": [
                {"name": "name", "type": "string"},
                {"name": "age", "type": "int"},
                {"name": "%s", "type": {"type": "array", "items": %s}}
              ]
            }
            """.formatted(arrayFieldName, itemType);
    }

    @Test
    public void testWithDoubleArraySpecialValues() throws SQLException, InitializationException {
        useSchema(createPersonSchema("measurements", "\"double\""));

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "measurements": ["NaN", "Infinity", "-Infinity", 1.5]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        final Map<String, Object> results = getResults();
        assertArrayEquals(new Double[] {Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 1.5}, (Double[]) results.get("measurements"));
    }

    @Test
    public void testWithTimeArray() throws InitializationException {
        useSchema(createPersonSchema("clock_times", """
            {"type": "int", "logicalType": "time-millis"}"""));

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "clock_times": [36930123]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_FAILURE, 1);
    }

    @Test
    public void testWithUuidFieldIntoIntegerArray() throws InitializationException {
        useSchema("""
            {
              "type": "record",
              "name": "person",
              "fields": [
                {"name": "name", "type": "string"},
                {"name": "age", "type": "int"},
                {"name": "scores", "type": {"type": "string", "logicalType": "uuid"}}
              ]
            }
            """);

        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "scores": "0f8fad5b-d9cb-469f-a165-70867728950e"
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_FAILURE, 1);
    }

    @Test
    public void testWithMixedCaseEnumArray() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "mixed_case_statuses": ["open", "closed"]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        assertEquals("open,closed", queryValue("SELECT array_to_string(mixed_case_statuses, ',') FROM person"));
    }

    @Test
    public void testWithEnumArrayOutsideSearchPath() throws SQLException {
        runner.enqueue("""
            {
              "name": "John Doe",
              "age": 50,
              "outside_search_path_statuses": ["enabled", "disabled"]
            }
            """);
        runner.run();
        runner.assertAllFlowFilesTransferred(PutDatabaseRecord.REL_SUCCESS, 1);

        assertEquals("enabled,disabled", queryValue("SELECT array_to_string(outside_search_path_statuses, ',') FROM person"));
    }

    private static void truncateTable() throws SQLException {
        try (final Connection connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
            final String sqlQuery = "TRUNCATE TABLE person";
            try (final PreparedStatement preparedStatement = connection.prepareStatement(sqlQuery)) {
                preparedStatement.execute();
            }
        }
    }

    private Map<String, Object> getResults() throws SQLException {
        try (final Connection connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
            final String sqlQuery = "SELECT * FROM person";
            final Map<String, Object> resultsMap = new HashMap<>();

            try (final PreparedStatement preparedStatement = connection.prepareStatement(sqlQuery);
                 final ResultSet resultSet = preparedStatement.executeQuery()) {

                final ResultSetMetaData metaData = resultSet.getMetaData();
                final int columnCount = metaData.getColumnCount();

                while (resultSet.next()) {
                    for (int i = 1; i <= columnCount; i++) {
                        final String columnName = metaData.getColumnName(i);
                        final Object columnValue = resultSet.getObject(i);
                        resultsMap.put(columnName, columnValue instanceof final Array sqlArray ? sqlArray.getArray() : columnValue);
                    }
                }
            }

            assertEquals("John Doe", resultsMap.get("name"));
            assertEquals(50, resultsMap.get("age"));

            return resultsMap;
        }
    }

    private String createJson(final long lastTransactionTime) {
        return createJson(Long.toString(lastTransactionTime));
    }

    private String createJson(final String lastTransactionTime) {
        return """
            {
              "name": "John Doe",
              "age": 50,
              "lastTransactionTime": "%s"
            }""".formatted(lastTransactionTime);
    }
}
