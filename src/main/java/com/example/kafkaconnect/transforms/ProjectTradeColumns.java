package com.example.kafkaconnect.transforms;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.connect.connector.ConnectRecord;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.transforms.Transformation;

public class ProjectTradeColumns<R extends ConnectRecord<R>> implements Transformation<R> {

    public static final String FIELDS_CONFIG = "fields";
    public static final String PAYLOAD_FIELD_CONFIG = "payload.field";

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(FIELDS_CONFIG, Type.STRING, "trade_id,account_id,timestamp", Importance.HIGH,
                    "Comma-separated fields to extract from the payload.")
            .define(PAYLOAD_FIELD_CONFIG, Type.STRING, "payload_json", Importance.HIGH,
                    "Field that stores the full serialized payload.");

    private List<String> fields;
    private String payloadField;

    @Override
    public R apply(R record) {
        Object value = record.value();
        if (value == null) {
            return record;
        }

        Map<String, Object> source = asMap(value);
        LinkedHashMap<String, Object> projected = new LinkedHashMap<>();
        for (String field : fields) {
            projected.put(field, source.get(field));
        }

        if (!source.containsKey(payloadField)) {
            throw new ConnectException("Expected payload field '%s' to be present before projection."
                    .formatted(payloadField));
        }
        projected.put(payloadField, source.get(payloadField));

        return record.newRecord(
                record.topic(),
                record.kafkaPartition(),
                record.keySchema(),
                record.key(),
                null,
                projected,
                record.timestamp());
    }

    @Override
    public ConfigDef config() {
        return CONFIG_DEF;
    }

    @Override
    public void close() {
    }

    @Override
    public void configure(Map<String, ?> configs) {
        AbstractConfig config = new AbstractConfig(CONFIG_DEF, configs);
        fields = Stream.of(config.getString(FIELDS_CONFIG).split(","))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .toList();
        payloadField = config.getString(PAYLOAD_FIELD_CONFIG);
    }

    private Map<String, Object> asMap(Object value) {
        if (value instanceof Map<?, ?> rawMap) {
            @SuppressWarnings("unchecked")
            Map<String, Object> typedMap = (Map<String, Object>) rawMap;
            return typedMap;
        }
        throw new ConnectException("ProjectTradeColumns requires schemaless map values.");
    }
}
