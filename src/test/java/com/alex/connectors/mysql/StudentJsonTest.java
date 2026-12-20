package com.alex.connectors.mysql;

import com.alex.connectors.mysql.model.Student;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StudentJsonTest {

    private static List<Student> parse(String record) {
        List<Student> out = new ArrayList<>();
        new StudentJson.Parser().flatMap(record, new ListCollector<>(out));
        return out;
    }

    @Test
    void roundTripsThroughJson() throws Exception {
        Student s = new Student(7, "student7", "password7", 25);
        assertEquals(s, StudentJson.fromJson(StudentJson.toJson(s)));
    }

    @Test
    void parsesValidRecordAndIgnoresUnknownFields() {
        List<Student> out = parse("{\"id\":1,\"name\":\"a\",\"password\":\"p\",\"age\":20,\"extra\":true}");
        assertEquals(List.of(new Student(1, "a", "p", 20)), out);
    }

    @Test
    void dropsMalformedJson() {
        assertTrue(parse("not json").isEmpty());
    }

    @Test
    void dropsRecordWithMissingRequiredFields() {
        assertTrue(parse("{\"id\":1,\"age\":20}").isEmpty());
    }

    @Test
    void collectToListEmitsOneBatchAndSkipsEmptyWindows() throws Exception {
        KafkaToMySQL.CollectToList fn = new KafkaToMySQL.CollectToList();
        List<List<Student>> out = new ArrayList<>();
        Student a = new Student(1, "a", "p", 20);
        Student b = new Student(2, "b", "p", 21);

        fn.process(null, List.of(a, b), new ListCollector<>(out));
        fn.process(null, List.of(), new ListCollector<>(out));

        assertEquals(List.of(List.of(a, b)), out);
    }

    private static final class ListCollector<T> implements Collector<T> {
        private final List<T> list;

        ListCollector(List<T> list) {
            this.list = list;
        }

        @Override
        public void collect(T record) {
            list.add(record);
        }

        @Override
        public void close() {
        }
    }
}
