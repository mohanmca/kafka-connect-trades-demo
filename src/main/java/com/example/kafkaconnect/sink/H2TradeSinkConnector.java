package com.example.kafkaconnect.sink;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.sink.SinkConnector;

public class H2TradeSinkConnector extends SinkConnector {

    public static final String CONNECTION_URL_CONFIG = "connection.url";
    public static final String CONNECTION_USER_CONFIG = "connection.user";
    public static final String CONNECTION_PASSWORD_CONFIG = "connection.password";
    public static final String TABLE_NAME_CONFIG = "table.name";

    static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(CONNECTION_URL_CONFIG, Type.STRING, Importance.HIGH, "JDBC URL for the H2 database.")
            .define(CONNECTION_USER_CONFIG, Type.STRING, "sa", Importance.MEDIUM, "Database username.")
            .define(CONNECTION_PASSWORD_CONFIG, Type.PASSWORD, "", Importance.MEDIUM, "Database password.")
            .define(TABLE_NAME_CONFIG, Type.STRING, "trades", Importance.MEDIUM, "Sink table name.");

    private Map<String, String> originalProps = Map.of();

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        new AbstractConfig(CONFIG_DEF, props);
        originalProps = Map.copyOf(props);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return H2TradeSinkTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maxTasks) {
        return List.of(originalProps);
    }

    @Override
    public void stop() {
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }
}
