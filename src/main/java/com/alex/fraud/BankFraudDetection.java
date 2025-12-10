package com.alex.fraud;

import com.esotericsoftware.kryo.serializers.JavaSerializer;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.alex.fraud.config.FraudDetectionConfig;
import com.alex.fraud.functions.AlarmedCustomerCheckFunction;
import com.alex.fraud.functions.CityChangeProcessFunction;
import com.alex.fraud.functions.ExcessiveTransactionsFilter;
import com.alex.fraud.functions.LostCardCheckFunction;
import com.alex.fraud.model.AlarmedCustomer;
import com.alex.fraud.model.FraudAlert;
import com.alex.fraud.model.LostCard;
import com.alex.fraud.model.Transaction;

import java.net.URI;

/**
 * Main entry point for Bank Fraud Detection using Apache Flink.
 * Refactored following Flink best practices:
 * - Separated concerns with individual function classes
 * - Proper POJO classes with serialization
 * - Configuration externalized
 * - Better error handling and logging
 * - RichFunctions for lifecycle management
 */
public class BankFraudDetection {

    private static final Logger LOG = LoggerFactory.getLogger(BankFraudDetection.class);

    // State descriptors for broadcast state
    private static final MapStateDescriptor<String, AlarmedCustomer> ALARMED_CUST_STATE_DESCRIPTOR =
            new MapStateDescriptor<>(
                    FraudDetectionConfig.ALARMED_CUSTOMERS_STATE,
                    BasicTypeInfo.STRING_TYPE_INFO,
                    Types.POJO(AlarmedCustomer.class)
            );

    private static final MapStateDescriptor<String, LostCard> LOST_CARD_STATE_DESCRIPTOR =
            new MapStateDescriptor<>(
                    FraudDetectionConfig.LOST_CARDS_STATE,
                    BasicTypeInfo.STRING_TYPE_INFO,
                    Types.POJO(LostCard.class)
            );

    public static void main(String[] args) throws Exception {
        LOG.info("Starting Bank Fraud Detection Job");

        // Setup execution environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.getConfig().disableClosureCleaner().registerTypeWithKryoSerializer(URI.class, JavaSerializer.class);
        LOG.info("StreamExecutionEnvironment initialized");

        // Create broadcast streams for alarmed customers and lost cards
        DataStream<AlarmedCustomer> alarmedCustomers = createAlarmedCustomerStream(env);
        BroadcastStream<AlarmedCustomer> alarmedCustBroadcast = alarmedCustomers.broadcast(ALARMED_CUST_STATE_DESCRIPTOR);

        DataStream<LostCard> lostCards = createLostCardStream(env);
        BroadcastStream<LostCard> lostCardBroadcast = lostCards.broadcast(LOST_CARD_STATE_DESCRIPTOR);

        // Create transaction stream
        DataStream<Transaction> transactions = createTransactionStream(env);

        // Apply fraud detection rules
        DataStream<FraudAlert> alarmedCustomerAlerts = checkAlarmedCustomers(transactions, alarmedCustBroadcast);
        DataStream<FraudAlert> lostCardAlerts = checkLostCards(transactions, lostCardBroadcast);
        DataStream<FraudAlert> excessiveTransactionAlerts = checkExcessiveTransactions(transactions);
        DataStream<FraudAlert> cityChangeAlerts = checkFrequentCityChanges(transactions);

        // Union all fraud alerts
        DataStream<FraudAlert> allAlerts = alarmedCustomerAlerts
                .union(lostCardAlerts, excessiveTransactionAlerts, cityChangeAlerts);

        // Output results
        LOG.info("Setting up output sinks");
        allAlerts.print();
        allAlerts.addSink(createFileSink());

        // Execute job
        LOG.info("Starting job execution: {}", FraudDetectionConfig.JOB_NAME);
        env.execute(FraudDetectionConfig.JOB_NAME);
        LOG.info("Job completed successfully");
    }

    /**
     * Creates a stream of alarmed customers from file.
     */
    private static DataStream<AlarmedCustomer> createAlarmedCustomerStream(StreamExecutionEnvironment env) {
        LOG.info("Reading alarmed customers from: {}", FraudDetectionConfig.ALARMED_CUSTOMERS_PATH);

        return env.readTextFile(FraudDetectionConfig.ALARMED_CUSTOMERS_PATH)
                .map(new MapFunction<String, AlarmedCustomer>() {
                    @Override
                    public AlarmedCustomer map(String value) {
                        LOG.info("Loaded alarmed customer: {}", value);
                        return new AlarmedCustomer(value);
                    }
                });
    }

    /**
     * Creates a stream of lost cards from file.
     */
    private static DataStream<LostCard> createLostCardStream(StreamExecutionEnvironment env) {
        LOG.info("Reading lost cards from: {}", FraudDetectionConfig.LOST_CARDS_PATH);

        return env.readTextFile(FraudDetectionConfig.LOST_CARDS_PATH)
                .map(new MapFunction<String, LostCard>() {
                    @Override
                    public LostCard map(String value) {
                        LOG.info("Loaded lost card: {}", value);
                        return new LostCard(value);
                    }
                });
    }

    /**
     * Creates a stream of transactions from socket.
     */
    private static DataStream<Transaction> createTransactionStream(StreamExecutionEnvironment env) {
        LOG.info("Connecting to socket stream on {}:{} for transaction data",
                FraudDetectionConfig.SOCKET_HOST, FraudDetectionConfig.SOCKET_PORT);

        return env.socketTextStream(FraudDetectionConfig.SOCKET_HOST, FraudDetectionConfig.SOCKET_PORT)
                .map(new MapFunction<String, Transaction>() {
                    @Override
                    public Transaction map(String value) {
                        LOG.info(">>> Received transaction: {}", value);
                        Transaction transaction = Transaction.fromString(value);
                        LOG.info(">>> Transaction mapped to customer_id: {}", transaction.getCustomerId());
                        return transaction;
                    }
                });
    }

    /**
     * Checks transactions against alarmed customers.
     */
    private static DataStream<FraudAlert> checkAlarmedCustomers(
            DataStream<Transaction> transactions,
            BroadcastStream<AlarmedCustomer> alarmedCustomers) {

        LOG.info("Setting up alarmed customer check");
        return transactions
                .keyBy(Transaction::getCustomerId)
                .connect(alarmedCustomers)
                .process(new AlarmedCustomerCheckFunction(ALARMED_CUST_STATE_DESCRIPTOR));
    }

    /**
     * Checks transactions against lost cards.
     */
    private static DataStream<FraudAlert> checkLostCards(
            DataStream<Transaction> transactions,
            BroadcastStream<LostCard> lostCards) {

        LOG.info("Setting up lost card check");
        return transactions
                .keyBy(Transaction::getCustomerId)
                .connect(lostCards)
                .process(new LostCardCheckFunction(LOST_CARD_STATE_DESCRIPTOR));
    }

    /**
     * Checks for excessive transactions within a time window.
     */
    private static DataStream<FraudAlert> checkExcessiveTransactions(DataStream<Transaction> transactions) {
        LOG.info("Setting up excessive transactions check (>{} transactions)",
                FraudDetectionConfig.EXCESSIVE_TRANSACTION_THRESHOLD);

        return transactions
                .map(new MapFunction<Transaction, Tuple2<String, Integer>>() {
                    @Override
                    public Tuple2<String, Integer> map(Transaction transaction) {
                        return new Tuple2<>(transaction.getCustomerId(), 1);
                    }
                })
                .keyBy(tuple -> tuple.f0)
                .window(TumblingProcessingTimeWindows.of(FraudDetectionConfig.TRANSACTION_WINDOW_TIME))
                .sum(1)
                .flatMap(new ExcessiveTransactionsFilter());
    }

    /**
     * Checks for frequent city changes within a time window.
     */
    private static DataStream<FraudAlert> checkFrequentCityChanges(DataStream<Transaction> transactions) {
        LOG.info("Setting up frequent city change check");

        return transactions
                .keyBy(Transaction::getCustomerId)
                .window(TumblingProcessingTimeWindows.of(FraudDetectionConfig.CITY_CHANGE_WINDOW_TIME))
                .process(new CityChangeProcessFunction());
    }

    /**
     * Creates a file sink for fraud alerts.
     */
    private static StreamingFileSink<FraudAlert> createFileSink() {
        return StreamingFileSink
                .forRowFormat(
                        new Path(FraudDetectionConfig.OUTPUT_PATH),
                        new SimpleStringEncoder<FraudAlert>(FraudDetectionConfig.CHARSET_UTF8)
                )
                .withRollingPolicy(DefaultRollingPolicy.builder().build())
                .build();
    }
}
