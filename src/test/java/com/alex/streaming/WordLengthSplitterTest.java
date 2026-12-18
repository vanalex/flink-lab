package com.alex.streaming;

import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.TimerService;
import org.apache.flink.util.OutputTag;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@DisplayName("WordLengthSplitter Tests")
public class WordLengthSplitterTest {

    @Test
    @DisplayName("Should keep words shorter than the limit on the main output")
    public void testShortWordsStayOnMainOutput() {
        Result result = split(5, "be", "that");
        assertEquals(List.of(new Tuple2<>("be", 1), new Tuple2<>("that", 1)), result.main);
        assertEquals(List.of(), result.exact);
        assertEquals(List.of(), result.longer);
    }

    @Test
    @DisplayName("Should send words exactly as long as the limit to the exact side output")
    public void testExactWordsGoToExactSideOutput() {
        Result result = split(5, "sleep", "'tis'");
        assertEquals(List.of(), result.main);
        assertEquals(List.of("sleep", "'tis'"), result.exact);
        assertEquals(List.of(), result.longer);
    }

    @Test
    @DisplayName("Should send words longer than the limit to the longer side output")
    public void testLongWordsGoToLongerSideOutput() {
        Result result = split(5, "question");
        assertEquals(List.of(), result.main);
        assertEquals(List.of(), result.exact);
        assertEquals(List.of("question"), result.longer);
    }

    @Test
    @DisplayName("Should measure length in characters, not UTF-16 units")
    public void testCountsCodePoints() {
        // "𝄞" is one character stored as two UTF-16 units
        Result result = split(2, "𝄞a");
        assertEquals(List.of("𝄞a"), result.exact);
    }

    @Test
    @DisplayName("Should reject a limit below 1")
    public void testRejectsInvalidLength() {
        assertThrows(IllegalArgumentException.class, () -> new WordLengthSplitter(0));
    }

    private record Result(List<Tuple2<String, Integer>> main, List<String> exact, List<String> longer) {
    }

    private static Result split(int length, String... words) {
        Result result = new Result(new ArrayList<>(), new ArrayList<>(), new ArrayList<>());
        WordLengthSplitter splitter = new WordLengthSplitter(length);
        WordLengthSplitter.Context ctx = splitter.new Context() {
            @Override
            public Long timestamp() {
                return null;
            }

            @Override
            public TimerService timerService() {
                throw new UnsupportedOperationException();
            }

            @Override
            public <X> void output(OutputTag<X> tag, X value) {
                if (tag.equals(WordLengthSplitter.EXACT)) {
                    result.exact.add((String) value);
                } else if (tag.equals(WordLengthSplitter.LONGER)) {
                    result.longer.add((String) value);
                } else {
                    throw new IllegalArgumentException("unexpected tag " + tag);
                }
            }
        };
        ListCollector<Tuple2<String, Integer>> out = new ListCollector<>(result.main);
        for (String word : words) {
            splitter.processElement(new Tuple2<>(word, 1), ctx, out);
        }
        return result;
    }
}
