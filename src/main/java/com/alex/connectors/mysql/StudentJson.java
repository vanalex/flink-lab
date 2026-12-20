package com.alex.connectors.mysql;

import com.alex.connectors.mysql.model.Student;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * JSON &lt;-&gt; {@link Student}. Used by the producer to write records and by the job to read them.
 */
public final class StudentJson {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private StudentJson() {
    }

    public static String toJson(Student student) {
        try {
            return MAPPER.writeValueAsString(student);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Cannot serialize " + student, e);
        }
    }

    public static Student fromJson(String json) throws JsonProcessingException {
        return MAPPER.readValue(json, Student.class);
    }

    /**
     * Parses each Kafka record into a Student. A malformed record is logged and dropped instead of
     * failing the job: with no dead-letter topic, one bad message would otherwise restart the job forever.
     */
    public static class Parser implements FlatMapFunction<String, Student> {

        private static final long serialVersionUID = 1L;
        private static final Logger LOG = LoggerFactory.getLogger(Parser.class);

        @Override
        public void flatMap(String value, Collector<Student> out) {
            try {
                Student student = fromJson(value);
                if (student.name == null || student.password == null) {
                    LOG.warn("Dropping student with missing fields: {}", value);
                    return;
                }
                out.collect(student);
            } catch (JsonProcessingException e) {
                LOG.warn("Dropping malformed record: {}", value);
            }
        }
    }
}
