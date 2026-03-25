package com.example.kafkaconnect.local;

import com.example.kafkaconnect.sink.H2TradeSinkConnector;
import com.example.kafkaconnect.sink.H2TradeSinkTask;
import com.example.kafkaconnect.source.TradeSourceConnector;
import com.example.kafkaconnect.source.TradeSourceTask;
import com.example.kafkaconnect.transforms.PreservePayloadJson;
import com.example.kafkaconnect.transforms.ProjectTradeColumns;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.File;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.connect.data.SchemaAndValue;
import org.apache.kafka.connect.json.JsonConverter;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.sink.SinkRecord;
import org.h2.tools.RunScript;

public final class LocalDemoRunner {

    private static final String TOPIC = "trade-events";
    private static final String BOOTSTRAP_SERVERS = "127.0.0.1:9092";
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(30);

    private LocalDemoRunner() {
    }

    public static void main(String[] args) throws Exception {
        Path runtimeDir = createRuntimeDirectory();
        Path brokerConfig = writeBrokerConfig(runtimeDir);
        formatStorage(brokerConfig);

        Path brokerLog = runtimeDir.resolve("broker.log");
        Process brokerProcess = startBroker(brokerConfig, brokerLog);
        String h2Url = "jdbc:h2:file:" + runtimeDir.resolve("h2").resolve("trades").toAbsolutePath();

        try {
            waitForBroker();
            createTopic();
            initializeDatabase(h2Url);
            runPipeline(h2Url);
            printResults(h2Url, brokerLog);
        } finally {
            brokerProcess.destroy();
            brokerProcess.waitFor(10, TimeUnit.SECONDS);
        }
    }

    private static Path createRuntimeDirectory() throws IOException {
        String runId = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss").format(LocalDateTime.now());
        Path runtimeDir = Path.of("build", "local-runtime", runId).toAbsolutePath();
        Files.createDirectories(runtimeDir.resolve("kafka-data"));
        Files.createDirectories(runtimeDir.resolve("h2"));
        return runtimeDir;
    }

    private static Path writeBrokerConfig(Path runtimeDir) throws IOException {
        Properties properties = new Properties();
        properties.setProperty("process.roles", "broker,controller");
        properties.setProperty("node.id", "1");
        properties.setProperty("controller.quorum.voters", "1@127.0.0.1:9093");
        properties.setProperty("listeners", "PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093");
        properties.setProperty("advertised.listeners", "PLAINTEXT://127.0.0.1:9092");
        properties.setProperty("listener.security.protocol.map", "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT");
        properties.setProperty("controller.listener.names", "CONTROLLER");
        properties.setProperty("inter.broker.listener.name", "PLAINTEXT");
        properties.setProperty("log.dirs", runtimeDir.resolve("kafka-data").toString());
        properties.setProperty("num.partitions", "1");
        properties.setProperty("offsets.topic.replication.factor", "1");
        properties.setProperty("transaction.state.log.replication.factor", "1");
        properties.setProperty("transaction.state.log.min.isr", "1");
        properties.setProperty("group.initial.rebalance.delay.ms", "0");
        properties.setProperty("auto.create.topics.enable", "false");

        Path configFile = runtimeDir.resolve("broker.properties");
        try (var writer = Files.newBufferedWriter(configFile)) {
            properties.store(writer, "Local Kafka broker for the Kafka Connect trade demo.");
        }
        return configFile;
    }

    private static void formatStorage(Path brokerConfig) throws IOException, InterruptedException {
        Process process = baseJavaProcess()
                .command(baseJavaCommand("kafka.tools.StorageTool", "format",
                        "-t", Uuid.randomUuid().toString(),
                        "-c", brokerConfig.toString()))
                .inheritIO()
                .start();

        if (!process.waitFor(30, TimeUnit.SECONDS) || process.exitValue() != 0) {
            throw new IllegalStateException("Kafka storage formatting failed.");
        }
    }

    private static Process startBroker(Path brokerConfig, Path brokerLog) throws IOException {
        return baseJavaProcess()
                .command(baseJavaCommand("kafka.Kafka", brokerConfig.toString()))
                .redirectErrorStream(true)
                .redirectOutput(brokerLog.toFile())
                .start();
    }

    private static List<String> baseJavaCommand(String mainClass, String... args) {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        command.add("-cp");
        command.add(resolveClasspath());
        command.add(mainClass);
        command.addAll(List.of(args));
        return command;
    }

    private static String resolveClasspath() {
        Set<String> classpathEntries = new LinkedHashSet<>();
        ClassLoader classLoader = Thread.currentThread().getContextClassLoader();
        while (classLoader != null) {
            if (classLoader instanceof URLClassLoader urlClassLoader) {
                for (URL url : urlClassLoader.getURLs()) {
                    if ("file".equals(url.getProtocol())) {
                        try {
                            classpathEntries.add(Path.of(url.toURI()).toString());
                        } catch (Exception ignored) {
                        }
                    }
                }
            }
            classLoader = classLoader.getParent();
        }

        if (classpathEntries.isEmpty()) {
            return System.getProperty("java.class.path");
        }
        return String.join(File.pathSeparator, classpathEntries);
    }

    private static ProcessBuilder baseJavaProcess() {
        return new ProcessBuilder().directory(Path.of(".").toAbsolutePath().normalize().toFile());
    }

    private static void waitForBroker() throws InterruptedException {
        long deadline = System.nanoTime() + STARTUP_TIMEOUT.toNanos();
        while (System.nanoTime() < deadline) {
            try (AdminClient adminClient = AdminClient.create(Map.of("bootstrap.servers", BOOTSTRAP_SERVERS))) {
                adminClient.describeCluster().nodes().get(2, TimeUnit.SECONDS);
                return;
            } catch (Exception ignored) {
                Thread.sleep(1000);
            }
        }
        throw new IllegalStateException("Kafka broker did not start within " + STARTUP_TIMEOUT);
    }

    private static void createTopic() throws Exception {
        try (AdminClient adminClient = AdminClient.create(Map.of("bootstrap.servers", BOOTSTRAP_SERVERS))) {
            adminClient.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(10, TimeUnit.SECONDS);
        }
    }

    private static void initializeDatabase(String h2Url) throws Exception {
        try (Connection connection = DriverManager.getConnection(h2Url, "sa", "")) {
            RunScript.execute(connection, new StringReader(loadResource("db/init.sql")));
        }
    }

    private static void runPipeline(String h2Url) throws Exception {
        JsonConverter jsonConverter = new JsonConverter();
        jsonConverter.configure(Map.of("schemas.enable", false), false);

        TradeSourceTask sourceTask = new TradeSourceTask();
        sourceTask.start(Map.of(
                TradeSourceConnector.TOPIC_CONFIG, TOPIC,
                TradeSourceConnector.POLL_INTERVAL_MS_CONFIG, "100",
                TradeSourceConnector.BATCH_SIZE_CONFIG, "5",
                TradeSourceConnector.SYMBOLS_CONFIG, "AAPL,MSFT,NVDA,TSLA"));

        H2TradeSinkTask sinkTask = new H2TradeSinkTask();
        sinkTask.start(Map.of(
                H2TradeSinkConnector.CONNECTION_URL_CONFIG, h2Url,
                H2TradeSinkConnector.CONNECTION_USER_CONFIG, "sa",
                H2TradeSinkConnector.CONNECTION_PASSWORD_CONFIG, "",
                H2TradeSinkConnector.TABLE_NAME_CONFIG, "trades"));

        PreservePayloadJson<SinkRecord> preservePayload = new PreservePayloadJson<>();
        preservePayload.configure(Map.of(PreservePayloadJson.FIELD_NAME_CONFIG, "payload_json"));

        ProjectTradeColumns<SinkRecord> projectTradeColumns = new ProjectTradeColumns<>();
        projectTradeColumns.configure(Map.of(
                ProjectTradeColumns.FIELDS_CONFIG, "trade_id,account_id,timestamp",
                ProjectTradeColumns.PAYLOAD_FIELD_CONFIG, "payload_json"));

        try (KafkaProducer<String, byte[]> producer = createProducer();
             KafkaConsumer<String, byte[]> consumer = createConsumer()) {
            consumer.subscribe(List.of(TOPIC));

            int targetRecords = 10;
            int producedCount = 0;
            while (producedCount < targetRecords) {
                for (SourceRecord sourceRecord : sourceTask.poll()) {
                    byte[] json = jsonConverter.fromConnectData(sourceRecord.topic(), sourceRecord.valueSchema(),
                            sourceRecord.value());
                    String key = extractTradeId(sourceRecord.value());
                    producer.send(new ProducerRecord<>(sourceRecord.topic(), key, json)).get(5, TimeUnit.SECONDS);
                    producedCount++;
                    if (producedCount >= targetRecords) {
                        break;
                    }
                }
            }

            List<SinkRecord> sinkRecords = new ArrayList<>();
            long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (sinkRecords.size() < targetRecords && System.nanoTime() < deadline) {
                ConsumerRecords<String, byte[]> consumerRecords = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, byte[]> consumerRecord : consumerRecords) {
                    SchemaAndValue schemaAndValue = jsonConverter.toConnectData(consumerRecord.topic(),
                            consumerRecord.value());
                    SinkRecord sinkRecord = new SinkRecord(
                            consumerRecord.topic(),
                            consumerRecord.partition(),
                            null,
                            consumerRecord.key(),
                            schemaAndValue.schema(),
                            schemaAndValue.value(),
                            consumerRecord.offset());
                    sinkRecords.add(projectTradeColumns.apply(preservePayload.apply(sinkRecord)));
                }
            }

            if (sinkRecords.size() < targetRecords) {
                throw new IllegalStateException("Consumed %d records but expected %d."
                        .formatted(sinkRecords.size(), targetRecords));
            }

            sinkTask.put(sinkRecords);
        } finally {
            projectTradeColumns.close();
            preservePayload.close();
            sinkTask.stop();
            sourceTask.stop();
        }
    }

    private static KafkaProducer<String, byte[]> createProducer() {
        Properties properties = new Properties();
        properties.setProperty(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        properties.setProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        properties.setProperty(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        properties.setProperty(ProducerConfig.ACKS_CONFIG, "all");
        return new KafkaProducer<>(properties);
    }

    private static KafkaConsumer<String, byte[]> createConsumer() {
        Properties properties = new Properties();
        properties.setProperty(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        properties.setProperty(ConsumerConfig.GROUP_ID_CONFIG, "local-trade-demo");
        properties.setProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.setProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        properties.setProperty(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.setProperty(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        return new KafkaConsumer<>(properties);
    }

    private static String extractTradeId(Object value) {
        if (value instanceof Map<?, ?> rawMap) {
            Object tradeId = rawMap.get("trade_id");
            return tradeId == null ? null : String.valueOf(tradeId);
        }
        return null;
    }

    private static void printResults(String h2Url, Path brokerLog) throws Exception {
        try (Connection connection = DriverManager.getConnection(h2Url, "sa", "");
             Statement statement = connection.createStatement()) {
            try (ResultSet countResult = statement.executeQuery("SELECT COUNT(*) FROM trades")) {
                countResult.next();
                System.out.println("Rows written to H2: " + countResult.getInt(1));
            }

            try (ResultSet rows = statement.executeQuery(
                    "SELECT trade_id, account_id, \"timestamp\", payload_json FROM trades ORDER BY trade_id")) {
                while (rows.next()) {
                    System.out.printf(
                            "trade_id=%s account_id=%s timestamp=%s payload_json=%s%n",
                            rows.getString("trade_id"),
                            rows.getString("account_id"),
                            rows.getString("timestamp"),
                            rows.getString("payload_json"));
                }
            }
        }
        System.out.println("Broker log: " + brokerLog);
    }

    private static String loadResource(String resourcePath) throws IOException {
        try (InputStream inputStream = LocalDemoRunner.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (inputStream != null) {
                return new String(inputStream.readAllBytes());
            }
        }

        Path filesystemPath = Path.of(resourcePath);
        if (Files.exists(filesystemPath)) {
            return Files.readString(filesystemPath);
        }

        throw new IllegalStateException("Missing resource: " + resourcePath);
    }
}
