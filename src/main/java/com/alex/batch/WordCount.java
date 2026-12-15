package com.alex.batch;

import java.io.Serial;
import java.util.Locale;
import java.util.regex.Pattern;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.util.Collector;

/**
 * Batch word count: prints (word, occurrences) for every distinct word, ignoring case.
 * <p>
 * Optional arguments:
 *   --input &lt;path&gt;  text file to count (default: a built-in Hamlet excerpt)
 */
public class WordCount {

    private static final String[] WORDS = {
            "To be, or not to be,--that is the question:--",
            "Whether 'tis nobler in the mind to suffer",
            "The slings and arrows of outrageous fortune",
            "Or to take arms against a sea of troubles,",
            "And by opposing end them?--To die,--to sleep,--",
            "No more; and by a sleep to say we end",
            "The heartache, and the thousand natural shocks",
            "That flesh is heir to,--'tis a consummation",
            "Devoutly to be wish'd. To die,--to sleep;--",
            "To sleep! perchance to dream:--ay, there's the rub;",
            "For in that sleep of death what dreams may come,",
            "When we have shuffled off this mortal coil,",
            "Must give us pause: there's the respect",
            "That makes calamity of so long life;",
            "For who would bear the whips and scorns of time,",
            "The oppressor's wrong, the proud man's contumely,",
            "The pangs of despis'd love, the law's delay,",
            "The insolence of office, and the spurns",
            "That patient merit of the unworthy takes,",
            "When he himself might his quietus make",
            "With a bare bodkin? who would these fardels bear,",
            "To grunt and sweat under a weary life,",
            "But that the dread of something after death,--",
            "The undiscover'd country, from whose bourn",
            "No traveller returns,--puzzles the will,",
            "And makes us rather bear those ills we have",
            "Than fly to others that we know not of?",
            "Thus conscience does make cowards of us all;",
            "And thus the native hue of resolution",
            "Is sicklied o'er with the pale cast of thought;",
            "And enterprises of great pith and moment,",
            "With this regard, their currents turn awry,",
            "And lose the name of action.--Soft you now!",
            "The fair Ophelia!--Nymph, in thy orisons",
            "Be all my sins remember'd."
    };

    public static void main(String[] args) throws Exception {
        final ParameterTool params = ParameterTool.fromArgs(args);
        final ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
        // make parameters available in the web interface
        env.getConfig().setGlobalJobParameters(params);

        DataSet<String> lines = params.has("input")
                ? env.readTextFile(params.get("input"))
                : env.fromElements(WORDS);

        lines.flatMap(new Tokenizer())
                .groupBy(0)
                .sum(1)
                .print();
    }

    /** Splits a line into lower-cased (word, 1) pairs. Apostrophes are part of the word. */
    static final class Tokenizer implements FlatMapFunction<String, Tuple2<String, Integer>> {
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
}
