package com.example.kafkaconnect.source;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

public class TradeSourceTask extends SourceTask {

    private final AtomicLong sequence = new AtomicLong();
    private String topic;
    private int pollIntervalMs;
    private int batchSize;
    private List<String> symbols;
    private volatile boolean running;

    @Override
    public String version() {
        return "1.0.0";
    }

    @Override
    public void start(Map<String, String> props) {
        AbstractConfig config = new AbstractConfig(TradeSourceConnector.CONFIG_DEF, props);
        topic = config.getString(TradeSourceConnector.TOPIC_CONFIG);
        pollIntervalMs = config.getInt(TradeSourceConnector.POLL_INTERVAL_MS_CONFIG);
        batchSize = config.getInt(TradeSourceConnector.BATCH_SIZE_CONFIG);
        symbols = Stream.of(config.getString(TradeSourceConnector.SYMBOLS_CONFIG).split(","))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .toList();
        running = true;
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (!running) {
            return List.of();
        }
        Thread.sleep(pollIntervalMs);

        List<SourceRecord> records = new ArrayList<>(batchSize);
        for (int index = 0; index < batchSize; index++) {
            long position = sequence.incrementAndGet();
            Map<String, Object> trade = buildTrade(position);
            records.add(new SourceRecord(
                    Map.of("generator", "trade-source"),
                    Map.of("position", position),
                    topic,
                    null,
                    trade.get("trade_id"),
                    null,
                    trade));
        }
        return records;
    }

    @Override
    public void stop() {
        running = false;
    }

    private Map<String, Object> buildTrade(long position) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        String tradeId = "%06d".formatted(position);
        String timestamp = Instant.now().truncatedTo(ChronoUnit.SECONDS).toString();
        String symbol = symbols.get(random.nextInt(symbols.size()));
        double price = BigDecimal.valueOf(120 + (random.nextDouble() * 180))
                .setScale(2, RoundingMode.HALF_UP)
                .doubleValue();
        int quantity = random.nextInt(10, 501);
        String accountId = "%05d".formatted(random.nextInt(10000, 99999));

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("trade_id", tradeId);
        payload.put("symbol", symbol);
        payload.put("price", price);
        payload.put("quantity", quantity);
        payload.put("timestamp", timestamp);
        payload.put("message_type", "trade_data");
        payload.put("id", tradeId);
        payload.put("account_id", accountId);
        payload.put("trade_time", timestamp);
        return payload;
    }
}
