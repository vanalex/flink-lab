package com.alex.connectors.mysql;

import com.alex.connectors.mysql.model.Student;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * Test data for {@link KafkaToMySQL}: writes students as JSON to the {@code student} topic in Redpanda.
 * The record key is the student id, so all versions of one student land in the same partition.
 *
 * <p>Arguments (all optional): {@code --brokers localhost:9092 --topic student --count 100 --interval-ms 500}
 */
public class StudentProducer {

    public static void main(String[] args) throws InterruptedException {
        ParameterTool params = ParameterTool.fromArgs(args);
        String brokers = params.get("brokers", "localhost:9092");
        String topic = params.get("topic", "student");
        int count = params.getInt("count", 100);
        long intervalMs = params.getLong("interval-ms", 500);

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                Student student = new Student(i, "student" + i, "password" + i, 18 + i % 10);
                String json = StudentJson.toJson(student);
                producer.send(new ProducerRecord<>(topic, String.valueOf(i), json), (meta, e) -> {
                    if (e != null) {
                        System.err.println("Send failed: " + e.getMessage());
                    }
                });
                System.out.println("Sent " + json);
                Thread.sleep(intervalMs);
            }
            producer.flush();
        }
    }
}
