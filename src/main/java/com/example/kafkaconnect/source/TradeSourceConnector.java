package com.example.kafkaconnect.source;

import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Range;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

public class TradeSourceConnector extends SourceConnector {

    public static final String TOPIC_CONFIG = "topic";
    public static final String POLL_INTERVAL_MS_CONFIG = "poll.interval.ms";
    public static final String BATCH_SIZE_CONFIG = "batch.size";
    public static final String SYMBOLS_CONFIG = "symbols";

    static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(TOPIC_CONFIG, Type.STRING, "trade-events", Importance.HIGH, "Kafka topic for generated trades.")
            .define(POLL_INTERVAL_MS_CONFIG, Type.INT, 1000, Range.atLeast(10), Importance.MEDIUM,
                    "Delay between batches.")
            .define(BATCH_SIZE_CONFIG, Type.INT, 5, Range.atLeast(1), Importance.MEDIUM,
                    "Number of records emitted per poll.")
            .define(SYMBOLS_CONFIG, Type.STRING, "AAPL,MSFT,NVDA,TSLA,AMZN", Importance.MEDIUM,
                    "Comma-separated ticker symbols.");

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
        return TradeSourceTask.class;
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
