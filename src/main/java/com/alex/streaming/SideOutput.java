package com.alex.streaming;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import com.alex.common.Hamlet;
import com.alex.common.Tokenizer;

/**
 * Side outputs: one operator splits a word stream three ways by word length.
 * <ul>
 *   <li>{@code short} words (shorter than the limit) stay on the main output and get a running word count</li>
 *   <li>{@code exact} words (exactly the limit) go to a side output and are printed as they arrive</li>
 *   <li>{@code long} words (longer than the limit) go to another side output and are printed as they arrive</li>
 * </ul>
 * Each printed line starts with the stream's name, e.g. {@code long:3> question}.
 * <p>
 * Optional arguments:
 *   --length &lt;n&gt;    word length that separates the streams (default: 5)
 *   --port &lt;port&gt;  read lines from a socket, e.g. one opened with "nc -lk 9999"
 *                  (default: a built-in Hamlet excerpt, after which the job ends)
 *   --host &lt;host&gt;  socket host, only used with --port (default: localhost)
 * <p>
 * On Java 17+, Flink 1.13 needs these JVM options to run this job:
 *   --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED
 */
public class SideOutput {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // make parameters available in the web interface
        env.getConfig().setGlobalJobParameters(params);

        DataStream<String> lines = params.has("port")
                ? env.socketTextStream(params.get("host", "localhost"), params.getInt("port"))
                : env.fromElements(Hamlet.LINES);

        // process() returns a SingleOutputStreamOperator: only that type exposes getSideOutput()
        SingleOutputStreamOperator<Tuple2<String, Integer>> shortWords = lines
                .flatMap(new Tokenizer()).name("tokenize")
                .process(new WordLengthSplitter(params.getInt("length", 5))).name("split by length");

        shortWords
                .keyBy(wordCount -> wordCount.f0)
                .sum(1).name("count short words")
                .print("short");

        shortWords.getSideOutput(WordLengthSplitter.EXACT).print("exact");
        shortWords.getSideOutput(WordLengthSplitter.LONGER).print("long");

        // streaming jobs only start when execute() is called
        env.execute("Streaming Side Outputs");
    }
}
