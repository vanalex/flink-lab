package com.alex.connectors.mysql;

import com.alex.connectors.mysql.model.Student;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.windowing.ProcessAllWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;

/**
 * Redpanda (topic {@code student}) -> Flink -> MySQL ({@code test.Student}).
 *
 * <p>Pipeline: KafkaSource reads JSON strings, {@link StudentJson.Parser} turns them into {@link Student}s,
 * a tumbling processing-time {@code windowAll} collects each window's students into one list, and
 * {@link SinkToMySQL} writes that list as a single JDBC batch.
 *
 * <p>{@code windowAll} is a non-keyed window, so it always runs with parallelism 1: every record goes through
 * one task. That is fine for a demo and is what makes "one batch per window" possible.
 *
 * <p>Arguments (all optional):
 * <pre>
 *   --brokers localhost:9092   --topic student   --group-id flink-lab-mysql
 *   --window-seconds 10
 *   --jdbc-url ...   --jdbc-user root   --jdbc-password root123456
 * </pre>
 */
public class KafkaToMySQL {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        String brokers = params.get("brokers", "localhost:9092");
        String topic = params.get("topic", "student");
        String groupId = params.get("group-id", "flink-lab-mysql");
        int windowSeconds = params.getInt("window-seconds", 10);
        MySqlConfig mysql = new MySqlConfig(
                params.get("jdbc-url", MySqlConfig.DEFAULT_URL),
                params.get("jdbc-user", MySqlConfig.DEFAULT_USER),
                params.get("jdbc-password", MySqlConfig.DEFAULT_PASSWORD));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().setGlobalJobParameters(params);

        // FLIP-27 source (the replacement for FlinkKafkaConsumer). Starts from the committed offsets of the
        // consumer group, or from the earliest offset the first time the group runs.
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(brokers)
                .setTopics(topic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<Student> students = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "redpanda-" + topic)
                .flatMap(new StudentJson.Parser())
                .name("parse-json");

        students
                .windowAll(TumblingProcessingTimeWindows.of(Time.seconds(windowSeconds)))
                .process(new CollectToList())
                .name("batch-per-" + windowSeconds + "s")
                .addSink(new SinkToMySQL(mysql))
                .name("mysql-student")
                // windowAll emits from one task, so more sink tasks would only open idle connections.
                .setParallelism(1);

        env.execute("Kafka to MySQL (student)");
    }

    /** Emits one list per window with every student that arrived in it; empty windows emit nothing. */
    static class CollectToList extends ProcessAllWindowFunction<Student, List<Student>, TimeWindow> {

        private static final long serialVersionUID = 1L;

        @Override
        public void process(Context context, Iterable<Student> elements, Collector<List<Student>> out) {
            List<Student> batch = new ArrayList<>();
            elements.forEach(batch::add);
            if (!batch.isEmpty()) {
                out.collect(batch);
            }
        }
    }
}
