package ru.mai.bigdata.flink;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import ru.mai.bigdata.flink.model.StarRecord;
import ru.mai.bigdata.flink.sink.PostgresStarSink;

/**
 * Streaming-джоба: Kafka-топик с JSON-строками mock_data -> модель "звезда" в PostgreSQL.
 *
 * <pre>
 *   KafkaSource (JSON string)
 *        |
 *   JsonToStarRecord  -- некорректные сообщения --> side output -> лог TaskManager
 *        |
 *   PostgresStarSink  (upsert измерений + insert факта, commit на checkpoint)
 * </pre>
 *
 * Параметры (аргумент {@code --name value} > переменная окружения > значение по умолчанию):
 * <pre>
 *   --kafka.bootstrap   KAFKA_BOOTSTRAP_SERVERS   kafka:9092
 *   --kafka.topic       KAFKA_TOPIC               mock_data
 *   --kafka.group       KAFKA_GROUP_ID            flink-star-schema
 *   --jdbc.url          JDBC_URL                  jdbc:postgresql://postgres:5432/petshop
 *   --jdbc.user         JDBC_USER                 postgres
 *   --jdbc.password     JDBC_PASSWORD             postgres
 *   --sink.batch.size   SINK_BATCH_SIZE           200
 *   --checkpoint.ms     CHECKPOINT_INTERVAL_MS    5000
 * </pre>
 */
public final class StarSchemaJob {

    public static final String JOB_NAME = "kafka-mock-data-to-postgres-star";

    private StarSchemaJob() {
    }

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);

        String bootstrap = param(params, "kafka.bootstrap", "KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
        String topic = param(params, "kafka.topic", "KAFKA_TOPIC", "mock_data");
        String groupId = param(params, "kafka.group", "KAFKA_GROUP_ID", "flink-star-schema");
        String jdbcUrl = param(params, "jdbc.url", "JDBC_URL", "jdbc:postgresql://postgres:5432/petshop");
        String jdbcUser = param(params, "jdbc.user", "JDBC_USER", "postgres");
        String jdbcPassword = param(params, "jdbc.password", "JDBC_PASSWORD", "postgres");
        int batchSize = Integer.parseInt(param(params, "sink.batch.size", "SINK_BATCH_SIZE", "200"));
        long checkpointMs = Long.parseLong(param(params, "checkpoint.ms", "CHECKPOINT_INTERVAL_MS", "5000"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // На checkpoint sink коммитит буфер в PostgreSQL, а KafkaSource фиксирует offset'ы.
        env.enableCheckpointing(checkpointMs, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000);

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(topic)
                .setGroupId(groupId)
                // продолжаем с закоммиченного offset'а группы, а при первом запуске читаем топик с начала
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperty("partition.discovery.interval.ms", "30000")
                .setProperty("commit.offsets.on.checkpoint", "true")
                .build();

        DataStream<String> messages = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "kafka-source: " + topic)
                .uid("kafka-source");

        SingleOutputStreamOperator<StarRecord> starRecords = messages
                .process(new JsonToStarRecord())
                .name("json-to-star-schema")
                .uid("json-to-star-schema");

        starRecords.getSideOutput(JsonToStarRecord.INVALID)
                .print("INVALID")
                .name("invalid-messages-log")
                .uid("invalid-messages-log");

        starRecords
                .addSink(new PostgresStarSink(jdbcUrl, jdbcUser, jdbcPassword, batchSize))
                .name("postgres-star-schema-sink")
                .uid("postgres-star-schema-sink");

        env.execute(JOB_NAME);
    }

    private static String param(ParameterTool params, String key, String envVar, String defaultValue) {
        if (params.has(key)) {
            return params.get(key);
        }
        String fromEnv = System.getenv(envVar);
        return fromEnv == null || fromEnv.isBlank() ? defaultValue : fromEnv;
    }
}
