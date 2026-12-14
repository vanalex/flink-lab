package com.alex.joins;

import org.apache.flink.api.common.functions.JoinFunction;
import org.apache.flink.api.java.DataSet;
import org.apache.flink.api.java.ExecutionEnvironment;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.api.java.utils.ParameterTool;

/**
 * Right outer join: every location, with "NULL" when no person matches.
 * Output format: (id, person_name, location).
 */
public class RightOuterJoin {

    public static void main(String[] args) throws Exception {
        final ExecutionEnvironment env = ExecutionEnvironment.getExecutionEnvironment();
        final ParameterTool params = ParameterTool.fromArgs(args);
        // make parameters available in the web interface
        env.getConfig().setGlobalJobParameters(params);

        // (1, John)
        DataSet<Tuple2<Integer, String>> personSet = JoinInputs.readIdValuePairs(env, JoinInputs.persons(params));
        // (1, DC)
        DataSet<Tuple2<Integer, String>> locationSet = JoinInputs.readIdValuePairs(env, JoinInputs.locations(params));

        DataSet<Tuple3<Integer, String, String>> joined = personSet.rightOuterJoin(locationSet)
                .where(0).equalTo(0)
                .with(new JoinFunction<Tuple2<Integer, String>, Tuple2<Integer, String>, Tuple3<Integer, String, String>>() {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public Tuple3<Integer, String, String> join(Tuple2<Integer, String> person, Tuple2<Integer, String> location) {
                        if (person == null) {
                            return new Tuple3<>(location.f0, "NULL", location.f1);
                        }
                        return new Tuple3<>(person.f0, person.f1, location.f1);
                    }
                });

        JoinOutput.emit(env, params, joined, "Right Outer Join Example");
    }
}
