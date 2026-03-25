package com.example.kafkaconnect.sink;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.Collection;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.types.Password;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.sink.SinkRecord;
import org.apache.kafka.connect.sink.SinkTask;

public class H2TradeSinkTask extends SinkTask {

    private Connection connection;
    private String mergeSql;

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        AbstractConfig config = new AbstractConfig(H2TradeSinkConnector.CONFIG_DEF, props);
        String connectionUrl = config.getString(H2TradeSinkConnector.CONNECTION_URL_CONFIG);
        String username = config.getString(H2TradeSinkConnector.CONNECTION_USER_CONFIG);
        Password password = config.getPassword(H2TradeSinkConnector.CONNECTION_PASSWORD_CONFIG);
        String tableName = config.getString(H2TradeSinkConnector.TABLE_NAME_CONFIG);

        try {
            Class.forName("org.h2.Driver");
            connection = DriverManager.getConnection(connectionUrl, username, password.value());
            connection.setAutoCommit(false);
            mergeSql = "MERGE INTO " + tableName
                    + " (trade_id, account_id, \"timestamp\", payload_json) KEY (trade_id) VALUES (?, ?, ?, ?)";
        } catch (SQLException | ClassNotFoundException exception) {
            throw new ConnectException("Unable to start H2 sink task.", exception);
        }
    }

    @Override
    public void put(Collection<SinkRecord> records) {
        if (records.isEmpty()) {
            return;
        }

        try (PreparedStatement statement = connection.prepareStatement(mergeSql)) {
            for (SinkRecord record : records) {
                Map<String, Object> value = asMap(record.value());
                statement.setString(1, asString(value.get("trade_id")));
                statement.setString(2, asString(value.get("account_id")));
                statement.setString(3, asString(value.get("timestamp")));
                statement.setString(4, asString(value.get("payload_json")));
                statement.addBatch();
            }
            statement.executeBatch();
            connection.commit();
        } catch (SQLException exception) {
            rollbackQuietly();
            throw new ConnectException("Failed to write records into H2.", exception);
        }
    }

    @Override
    public void stop() {
        if (connection == null) {
            return;
        }
        try {
            connection.close();
        } catch (SQLException exception) {
            throw new ConnectException("Failed to close H2 connection.", exception);
        }
    }

    private Map<String, Object> asMap(Object value) {
        if (value instanceof Map<?, ?> rawMap) {
            @SuppressWarnings("unchecked")
            Map<String, Object> typedMap = (Map<String, Object>) rawMap;
            return typedMap;
        }
        throw new ConnectException("Expected sink record value to be a schemaless map but found: " + value);
    }

    private String asString(Object value) {
        return value == null ? null : String.valueOf(value);
    }

    private void rollbackQuietly() {
        try {
            connection.rollback();
        } catch (SQLException ignored) {
        }
    }
}
