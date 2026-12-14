package com.alex.joins;

import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.utils.ParameterTool;

/**
 * Shared input handling for the join examples.
 *
 * Every example accepts optional arguments:
 *   --input1 &lt;path&gt;  persons file   (default: src/main/resources/joins/person.txt)
 *   --input2 &lt;path&gt;  locations file (default: src/main/resources/joins/location.txt)
 *   --output &lt;path&gt;  CSV output     (default: print to stdout)
 */
final class JoinInputs {

    static final String DEFAULT_PERSONS = "src/main/resources/joins/person.txt";
    static final String DEFAULT_LOCATIONS = "src/main/resources/joins/location.txt";

    private JoinInputs() {
    }

    /** Reads lines of the form "id,value" into (id, value) tuples. */
    static DataSet<Tuple2<Integer, String>> readIdValuePairs(ExecutionEnvironment env, String path) {
        return env.readTextFile(path).map(new ParseIdValue());
    }

    static String persons(ParameterTool params) {
        return params.get("input1", DEFAULT_PERSONS);
    }

    static String locations(ParameterTool params) {
        return params.get("input2", DEFAULT_LOCATIONS);
    }

    private static final class ParseIdValue implements MapFunction<String, Tuple2<Integer, String>> {
        private static final long serialVersionUID = 1L;

        @Override
        public Tuple2<Integer, String> map(String line) {
            String[] parts = line.split(",");
            return new Tuple2<>(Integer.parseInt(parts[0].trim()), parts[1].trim());
        }
    }
}
