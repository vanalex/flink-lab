package com.alex.batch;

import java.util.ArrayList;
import java.util.List;

import org.apache.flink.api.common.functions.util.ListCollector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

@DisplayName("WordCount Tokenizer Tests")
public class WordCountTokenizerTest {

    @Test
    @DisplayName("Should lower-case words and split on punctuation")
    public void testLowerCasesAndSplitsOnPunctuation() {
        assertEquals(List.of("to", "die", "to", "sleep"), tokenize("To die,--to sleep;--"));
    }

    @Test
    @DisplayName("Should keep apostrophes as part of the word")
    public void testKeepsApostrophes() {
        assertEquals(List.of("'tis", "wish'd", "there's", "o'er"), tokenize("'Tis wish'd: there's o'er"));
    }

    @Test
    @DisplayName("Should keep accented words whole")
    public void testKeepsAccentedWords() {
        assertEquals(List.of("mañana", "café"), tokenize("Mañana, CAFÉ!"));
    }

    @Test
    @DisplayName("Should emit repeated words once per occurrence with count 1")
    public void testEmitsOnePerOccurrence() {
        assertEquals(List.of(new Tuple2<>("be", 1), new Tuple2<>("be", 1)), flatMap("be be"));
    }

    @Test
    @DisplayName("Should emit nothing for lines without words")
    public void testEmitsNothingWithoutWords() {
        assertEquals(List.of(), tokenize(""));
        assertEquals(List.of(), tokenize(" --?! "));
    }

    private static List<String> tokenize(String line) {
        List<String> words = new ArrayList<>();
        for (Tuple2<String, Integer> pair : flatMap(line)) {
            words.add(pair.f0);
        }
        return words;
    }

    private static List<Tuple2<String, Integer>> flatMap(String line) {
        List<Tuple2<String, Integer>> out = new ArrayList<>();
        new WordCount.Tokenizer().flatMap(line, new ListCollector<>(out));
        return out;
    }
}
