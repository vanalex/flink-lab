package com.alex.joins;

import org.apache.flink.api.common.operators.Order;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.core.fs.FileSystem.WriteMode;

/** Writes the joined result to --output as CSV, or prints it when no output is given. */
final class JoinOutput {

    private JoinOutput() {
    }

    static void emit(ExecutionEnvironment env, ParameterTool params,
                     DataSet<Tuple3<Integer, String, String>> joined, String jobName) throws Exception {
        if (params.has("output")) {
            joined.writeAsCsv(params.get("output"), "\n", " ", WriteMode.OVERWRITE).setParallelism(1);
            env.execute(jobName);
        } else {
            // print() triggers execution itself; calling env.execute() afterwards would fail
            joined.sortPartition(0, Order.ASCENDING)
                    .setParallelism(1)
                    .print();
        }
    }
}
