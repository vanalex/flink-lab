package com.alex.common;

import java.io.Serial;
import java.util.Locale;
import java.util.regex.Pattern;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.util.Collector;

/** Splits a line into lower-cased (word, 1) pairs. Apostrophes are part of the word. */
public final class Tokenizer implements FlatMapFunction<String, Tuple2<String, Integer>> {
    @Serial
    private static final long serialVersionUID = 1L;
    private static final Pattern NON_WORD = Pattern.compile("[^\\p{L}\\p{N}']+");

    @Override
    public void flatMap(String line, Collector<Tuple2<String, Integer>> out) {
        for (String word : NON_WORD.split(line.toLowerCase(Locale.ROOT))) {
            if (!word.isEmpty()) {
                out.collect(new Tuple2<>(word, 1));
            }
        }
    }
}
