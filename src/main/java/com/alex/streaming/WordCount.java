package com.alex.streaming;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import com.alex.common.Hamlet;
import com.alex.common.Tokenizer;

/**
 * Streaming word count: prints an updated (word, running total) each time a word arrives, ignoring case.
 * <p>
 * Optional arguments:
 *   --port &lt;port&gt;  read lines from a socket, e.g. one opened with "nc -lk 9999"
 *                  (default: a built-in Hamlet excerpt, after which the job ends)
 *   --host &lt;host&gt;  socket host, only used with --port (default: localhost)
 * <p>
 * On Java 17+, Flink 1.13 needs these JVM options to run this job:
 *   --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.util=ALL-UNNAMED
 */
public class WordCount {

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // make parameters available in the web interface
        env.getConfig().setGlobalJobParameters(params);

        DataStream<String> lines = params.has("port")
                ? env.socketTextStream(params.get("host", "localhost"), params.getInt("port"))
                : env.fromElements(Hamlet.LINES);

        lines.flatMap(new Tokenizer()).name("tokenize")
                .keyBy(wordCount -> wordCount.f0)
                .sum(1).name("count")
                .print();

        // streaming jobs only start when execute() is called
        env.execute("Streaming Word Count");
    }
}
