package com.alex.streaming;

import java.io.Serial;

import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

/**
 * Routes (word, 1) pairs by word length:
 * <ul>
 *   <li>shorter than {@code length}: main output, unchanged, so they can be counted downstream</li>
 *   <li>exactly {@code length}: the {@link #EXACT} side output, as a plain word</li>
 *   <li>longer than {@code length}: the {@link #LONGER} side output, as a plain word</li>
 * </ul>
 * Side outputs can have a different type from the main output: here they carry {@code String}, not tuples.
 */
public final class WordLengthSplitter extends ProcessFunction<Tuple2<String, Integer>, Tuple2<String, Integer>> {
    @Serial
    private static final long serialVersionUID = 1L;

    /** Words exactly as long as the limit. Passing the type avoids the anonymous-subclass trick. */
    public static final OutputTag<String> EXACT = new OutputTag<>("exact-length-words", Types.STRING);
    /** Words longer than the limit. */
    public static final OutputTag<String> LONGER = new OutputTag<>("longer-words", Types.STRING);

    private final int length;

    public WordLengthSplitter(int length) {
        if (length < 1) {
            throw new IllegalArgumentException("length must be at least 1, was " + length);
        }
        this.length = length;
    }

    @Override
    public void processElement(Tuple2<String, Integer> wordCount, Context ctx, Collector<Tuple2<String, Integer>> out) {
        String word = wordCount.f0;
        int wordLength = word.codePointCount(0, word.length());
        if (wordLength < length) {
            out.collect(wordCount);
        } else if (wordLength == length) {
            ctx.output(EXACT, word);
        } else {
            ctx.output(LONGER, word);
        }
    }
}
