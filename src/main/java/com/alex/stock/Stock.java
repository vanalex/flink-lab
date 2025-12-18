package com.alex.stock;

import java.text.SimpleDateFormat;

import org.apache.flink.util.Collector;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple5;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;

import org.apache.flink.core.fs.Path;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.connector.file.src.FileSource;
import org.apache.flink.connector.file.src.reader.TextLineFormat;

/**
 * Apache Flink 1.13 Stock Analysis Application
 *
 * Required Maven dependency:
 * <dependency>
 *     <groupId>org.apache.flink</groupId>
 *     <artifactId>flink-connector-files</artifactId>
 *     <version>1.13.6</version>
 * </dependency>
 */
public class Stock {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // Configure checkpointing with better settings
        env.enableCheckpointing(5000); // Checkpoint every 5 seconds
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(1000); // Min 1 sec between checkpoints
        env.getCheckpointConfig().setCheckpointTimeout(60000); // Timeout after 60 seconds
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1); // Only 1 checkpoint at a time

        // Configure state backend (uncomment and configure as needed)
        // env.setStateBackend(new FsStateBackend("file:///path/to/checkpoints"));

        WatermarkStrategy<Tuple5<String, String, String, Double, Integer>> ws =
                WatermarkStrategy.<Tuple5<String, String, String, Double, Integer>>forMonotonousTimestamps()
                        .withTimestampAssigner(new StockTimestampAssigner());

        FileSource<String> source = FileSource
                .forRecordStreamFormat(new TextLineFormat(), new Path("src/main/resources/FUTURES_TRADES.txt"))
                .build();

        DataStream<Tuple5<String, String, String, Double, Integer>> data = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "file-source")
                .map(new StockMapFunction())
                .assignTimestampsAndWatermarks(ws);

        // Compute per window statistics
        DataStream<String> change = data
                .keyBy(new StockKeySelector())
                .window(TumblingEventTimeWindows.of(Time.minutes(1)))
                .process(new TrackChange());

        change.addSink(StreamingFileSink
                .forRowFormat(new Path("./report.txt"),
                        new SimpleStringEncoder<String>("UTF-8"))
                .withRollingPolicy(DefaultRollingPolicy.builder()
                        .withRolloverInterval(60000L) // Roll every 60 seconds
                        .withInactivityInterval(30000L) // Roll after 30 seconds of inactivity
                        .build())
                .build());

        // Alert when price change from one window to another is more than threshold
        DataStream<String> largeDelta = data
                .keyBy(new StockKeySelector())
                .window(TumblingEventTimeWindows.of(Time.minutes(5)))
                .process(new TrackLargeDelta(5.0));

        largeDelta.addSink(StreamingFileSink
                .forRowFormat(new Path("./Alert.txt"),
                        new SimpleStringEncoder<String>("UTF-8"))
                .withRollingPolicy(DefaultRollingPolicy.builder()
                        .withRolloverInterval(60000L)
                        .withInactivityInterval(30000L)
                        .build())
                .build());

        env.execute("Stock Analysis");
    }

    /**
     * Assigns timestamps based on the date and time fields in the tuple
     */
    public static class StockTimestampAssigner implements
            org.apache.flink.api.common.eventtime.SerializableTimestampAssigner<Tuple5<String, String, String, Double, Integer>> {

        private static final ThreadLocal<SimpleDateFormat> DATE_FORMAT =
                ThreadLocal.withInitial(() -> new SimpleDateFormat("dd/MM/yyyy HH:mm:ss"));

        @Override
        public long extractTimestamp(Tuple5<String, String, String, Double, Integer> event, long recordTimestamp) {
            try {
                return DATE_FORMAT.get().parse(event.f0 + " " + event.f1).getTime();
            } catch (Exception e) {
                System.err.println("Error parsing timestamp for event: " + event.f0 + " " + event.f1);
                e.printStackTrace();
                return 0L;
            }
        }
    }

    /**
     * Maps CSV lines to Tuple5 (date, time, symbol, price, volume)
     * Format: date,time,price,volume
     * Output: (date, time, "XYZ", price, volume)
     */
    public static class StockMapFunction implements MapFunction<String, Tuple5<String, String, String, Double, Integer>> {

        @Override
        public Tuple5<String, String, String, Double, Integer> map(String value) {
            try {
                String[] words = value.trim().split(",");

                if (words.length < 4) {
                    throw new IllegalArgumentException(
                            "Invalid input format: expected at least 4 fields (date,time,price,volume), got " + words.length);
                }

                // Parse and validate fields
                String date = words[0].trim();
                String time = words[1].trim();
                String symbol = "XYZ"; // TODO: Make this configurable or read from input
                Double price = Double.parseDouble(words[2].trim());
                Integer volume = Integer.parseInt(words[3].trim());

                // Validate parsed values
                if (price < 0) {
                    throw new IllegalArgumentException("Price cannot be negative: " + price);
                }
                if (volume < 0) {
                    throw new IllegalArgumentException("Volume cannot be negative: " + volume);
                }

                return new Tuple5<>(date, time, symbol, price, volume);

            } catch (NumberFormatException e) {
                System.err.println("Error parsing numbers in line: " + value);
                throw new RuntimeException("Failed to parse numeric values", e);
            } catch (Exception e) {
                System.err.println("Error processing line: " + value);
                throw new RuntimeException("Failed to process input line", e);
            }
        }
    }

    /**
     * Key selector that groups by stock symbol
     */
    public static class StockKeySelector implements KeySelector<Tuple5<String, String, String, Double, Integer>, String> {
        @Override
        public String getKey(Tuple5<String, String, String, Double, Integer> value) {
            return value.f2; // Group by symbol
        }
    }

    /**
     * Tracks changes in stock price and volume within 1-minute windows
     * Compares current window's max values with previous window's max values
     */
    public static class TrackChange extends
            ProcessWindowFunction<Tuple5<String, String, String, Double, Integer>, String, String, TimeWindow> {

        private transient ValueState<Double> prevWindowMaxTrade;
        private transient ValueState<Integer> prevWindowMaxVol;

        @Override
        public void process(String key, Context context,
                            Iterable<Tuple5<String, String, String, Double, Integer>> input,
                            Collector<String> out) throws Exception {

            String windowStart = "";
            String windowEnd = "";
            Double windowMaxTrade = null;
            Double windowMinTrade = null;
            Integer windowMaxVol = null;
            Integer windowMinVol = null;

            int elementCount = 0;

            // Process all elements in the window
            for (Tuple5<String, String, String, Double, Integer> element : input) {
                elementCount++;

                // Initialize with first element
                if (windowStart.isEmpty()) {
                    windowStart = element.f0 + ":" + element.f1;
                    windowMinTrade = element.f3;
                    windowMaxTrade = element.f3;
                    windowMinVol = element.f4;
                    windowMaxVol = element.f4;
                }

                // Update max/min trade price
                if (element.f3 > windowMaxTrade) {
                    windowMaxTrade = element.f3;
                }
                if (element.f3 < windowMinTrade) {
                    windowMinTrade = element.f3;
                }

                // Update max/min volume
                if (element.f4 > windowMaxVol) {
                    windowMaxVol = element.f4;
                }
                if (element.f4 < windowMinVol) {
                    windowMinVol = element.f4;
                }

                windowEnd = element.f0 + ":" + element.f1;
            }

            // Skip empty windows
            if (elementCount == 0) {
                return;
            }

            // Calculate percentage changes from previous window
            Double maxTradeChange = 0.0;
            Double maxVolChange = 0.0;

            if (prevWindowMaxTrade.value() != null && prevWindowMaxTrade.value() != 0) {
                maxTradeChange = ((windowMaxTrade - prevWindowMaxTrade.value()) / prevWindowMaxTrade.value()) * 100;
            }

            if (prevWindowMaxVol.value() != null && prevWindowMaxVol.value() != 0) {
                maxVolChange = ((windowMaxVol - prevWindowMaxVol.value()) * 1.0 / prevWindowMaxVol.value()) * 100;
            }

            // Output format: startTime - endTime, maxPrice, minPrice, priceChange%, maxVol, minVol, volChange%
            String output = String.format("%s - %s, %.2f, %.2f, %.2f, %d, %d, %.2f",
                    windowStart, windowEnd,
                    windowMaxTrade, windowMinTrade, maxTradeChange,
                    windowMaxVol, windowMinVol, maxVolChange);

            out.collect(output);

            // Update state for next window
            prevWindowMaxTrade.update(windowMaxTrade);
            prevWindowMaxVol.update(windowMaxVol);
        }

        @Override
        public void open(Configuration config) {
            // Initialize state descriptors
            prevWindowMaxTrade = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("prev_max_trade", BasicTypeInfo.DOUBLE_TYPE_INFO));

            prevWindowMaxVol = getRuntimeContext().getState(
                    new ValueStateDescriptor<>("prev_max_vol", BasicTypeInfo.INT_TYPE_INFO));
        }
    }

    /**
     * Detects large price changes between 5-minute windows
     * Alerts when the percentage change exceeds the threshold
     */
    public static class TrackLargeDelta extends
            ProcessWindowFunction<Tuple5<String, String, String, Double, Integer>, String, String, TimeWindow> {

        private final double threshold;
        private transient ValueState<Double> prevWindowMaxTrade;

        public TrackLargeDelta(double threshold) {
            this.threshold = threshold;
        }

        @Override
        public void process(String key, Context context,
                            Iterable<Tuple5<String, String, String, Double, Integer>> input,
                            Collector<String> out) throws Exception {

            Double prevMax = prevWindowMaxTrade.value();
            if (prevMax == null) {
                prevMax = 0.0;
            }

            Double currMax = 0.0;
            String currMaxTimeStamp = "";
            int elementCount = 0;

            // Find the maximum price in current window
            for (Tuple5<String, String, String, Double, Integer> element : input) {
                elementCount++;
                if (element.f3 > currMax) {
                    currMax = element.f3;
                    currMaxTimeStamp = element.f0 + ":" + element.f1;
                }
            }

            // Skip empty windows
            if (elementCount == 0) {
                return;
            }

            // Calculate and check if change exceeds threshold
            if (prevMax != 0.0) {
                Double maxTradePriceChange = ((currMax - prevMax) / prevMax) * 100;

                if (Math.abs(maxTradePriceChange) > threshold) {
                    String direction = maxTradePriceChange > 0 ? "increase" : "decrease";
                    String alert = String.format(
                            "ALERT: Large %s detected of %.2f%% (%.2f -> %.2f) at %s",
                            direction, Math.abs(maxTradePriceChange), prevMax, currMax, currMaxTimeStamp);
                    out.collect(alert);
                }
            }

            // Update state for next window
            prevWindowMaxTrade.update(currMax);
        }

        @Override
        public void open(Configuration config) {
            ValueStateDescriptor<Double> descriptor =
                    new ValueStateDescriptor<>("prev_max", BasicTypeInfo.DOUBLE_TYPE_INFO);
            prevWindowMaxTrade = getRuntimeContext().getState(descriptor);
        }
    }
}