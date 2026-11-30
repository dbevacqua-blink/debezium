/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.binlog;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.source.SourceConnector;
import org.apache.kafka.connect.source.SourceRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.debezium.config.CommonConnectorConfig;
import io.debezium.config.Configuration;
import io.debezium.connector.binlog.util.BinlogTestConnection;
import io.debezium.connector.binlog.util.TestHelper;
import io.debezium.connector.binlog.util.UniqueDatabase;
import io.debezium.data.Envelope;
import io.debezium.junit.logging.LogInterceptor;

/**
 * The binlog client's keepalive thread restores the connection when no event has arrived for
 * {@code connect.keep.alive.interval.ms}. That also happens when the connection is healthy but the
 * reader thread is blocked because the consumer is slow, and the client then resumes at its own
 * position, which can be part-way through a statement: after a rows event, with that statement's
 * TABLE_MAP behind it. The new binlog dump starts with a fake ROTATE event (timestamp 0). The
 * connector must still decode and emit the rest of the statement.
 *
 * @author Dominic Bevacqua
 */
public abstract class BinlogKeepAliveReconnectIT<C extends SourceConnector> extends AbstractBinlogConnectorIT<C> {

    private static final Path SCHEMA_HISTORY_PATH = Files.createTestingPath("file-schema-history-keepalive.txt").toAbsolutePath();

    /** Rows in the one statement; at ~500 bytes each they span ~125 rows events of 8 KB. */
    private static final int ROWS = 2_000;
    private static final long KEEP_ALIVE_INTERVAL_MS = 2_000;

    private final UniqueDatabase DATABASE = TestHelper.getUniqueDatabase("keepalive", "empty")
            .withDbHistoryPath(SCHEMA_HISTORY_PATH);

    @BeforeEach
    void beforeEach() {
        stopConnector();
        DATABASE.createAndInitialize();
        initializeConnectorTestFramework();
        Files.delete(SCHEMA_HISTORY_PATH);
    }

    @AfterEach
    void afterEach() {
        try {
            stopConnector();
        }
        finally {
            Files.delete(SCHEMA_HISTORY_PATH);
        }
    }

    @Test
    public void shouldNotLoseRowsWhenKeepAliveReconnectsPartWayThroughStatement() throws Exception {
        final LogInterceptor logInterceptor = new LogInterceptor(BinlogStreamingChangeEventSource.class);
        final Configuration config = DATABASE.defaultConfig()
                .with(BinlogConnectorConfig.USER, "snapper")
                .with(BinlogConnectorConfig.PASSWORD, "snapperpass")
                .with(BinlogConnectorConfig.SNAPSHOT_MODE, BinlogConnectorConfig.SnapshotMode.NO_DATA)
                .with(BinlogConnectorConfig.INCLUDE_SCHEMA_CHANGES, false)
                .with(BinlogConnectorConfig.KEEP_ALIVE_INTERVAL_MS, KEEP_ALIVE_INTERVAL_MS)
                // dispatch rows events as they are read rather than at the end of the transaction
                .with(BinlogConnectorConfig.BUFFER_SIZE_FOR_BINLOG_READER, 0)
                // small queues, so the reader thread blocks soon after the consumer stops reading
                .with(CommonConnectorConfig.MAX_BATCH_SIZE, 10)
                .with(CommonConnectorConfig.MAX_QUEUE_SIZE, 20)
                .build();

        start(getConnectorClass(), config);
        waitForStreamingRunning(getConnectorName(), DATABASE.getServerName(), "streaming");

        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute(
                    "CREATE TABLE fanout (id INT PRIMARY KEY, payload VARCHAR(512))",
                    "CREATE TABLE marker (id INT PRIMARY KEY)");
            connection.execute(fanoutInsert());
        }

        // Read nothing for a while. The test framework's queue (100 records) and the connector's
        // queue fill within the first few rows events of the statement, the binlog reader thread
        // blocks, and the keepalive thread sees no event for longer than its interval.
        TimeUnit.MILLISECONDS.sleep(4 * KEEP_ALIVE_INTERVAL_MS);

        try (BinlogTestConnection connection = getTestDatabaseConnection(DATABASE.getDatabaseName())) {
            connection.execute("INSERT INTO marker VALUES (1)");
        }

        final Set<Integer> ids = new HashSet<>();
        boolean markerSeen = false;
        final long deadline = System.currentTimeMillis() + TimeUnit.SECONDS.toMillis(waitTimeForRecords() * 10L);
        while (!markerSeen && System.currentTimeMillis() < deadline) {
            final SourceRecord record = consumeRecord();
            if (record == null) {
                continue;
            }
            if (record.topic().equals(DATABASE.topicForTable("marker"))) {
                markerSeen = true;
            }
            else if (record.topic().equals(DATABASE.topicForTable("fanout"))) {
                ids.add(((Struct) record.value()).getStruct(Envelope.FieldName.AFTER).getInt32("id"));
            }
        }

        assertThat(markerSeen).as("marker row after the statement").isTrue();
        // the scenario only tests anything if the keepalive did reconnect part-way through
        assertThat(logInterceptor.countOccurrences("Connected to binlog at")).as("binlog connections").isGreaterThan(1);
        assertThat(ids).as("rows of the statement").hasSize(ROWS);
    }

    private static String fanoutInsert() throws SQLException {
        final String payload = "x".repeat(500);
        final StringJoiner values = new StringJoiner(",", "INSERT INTO fanout (id, payload) VALUES ", "");
        for (int id = 1; id <= ROWS; id++) {
            values.add("(" + id + ",'" + payload + "')");
        }
        return values.toString();
    }
}
