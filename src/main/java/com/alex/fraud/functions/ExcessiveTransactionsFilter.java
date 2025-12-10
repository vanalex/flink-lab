package com.alex.fraud.functions;

import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.alex.fraud.config.FraudDetectionConfig;
import com.alex.fraud.model.FraudAlert;
import com.alex.fraud.model.Transaction;

import java.io.Serial;

/**
 * Filter to detect excessive transactions for a customer.
 * Uses RichFlatMapFunction for better lifecycle management following Flink best practices.
 */
public class ExcessiveTransactionsFilter extends RichFlatMapFunction<Tuple2<String, Integer>, FraudAlert> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ExcessiveTransactionsFilter.class);

    private transient int threshold;

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        this.threshold = FraudDetectionConfig.EXCESSIVE_TRANSACTION_THRESHOLD;
        LOG.info("[ExcessiveTxn] Initialized with threshold: {}", threshold);
    }

    @Override
    public void flatMap(Tuple2<String, Integer> value, Collector<FraudAlert> out) throws Exception {
        String customerId = value.f0;
        int transactionCount = value.f1;

        LOG.info("[ExcessiveTxn] Customer: {}, Transaction count: {}", customerId, transactionCount);

        if (transactionCount > threshold) {
            LOG.warn("*** ALARM *** [ExcessiveTxn] Customer {} has {} transactions (>{})",
                    customerId, transactionCount, threshold);

            // Create a simple transaction representation for the alert
            Transaction transaction = new Transaction();
            transaction.setCustomerId(customerId);

            FraudAlert alert = new FraudAlert(
                FraudAlert.AlertType.EXCESSIVE_TRANSACTIONS,
                transaction,
                String.format("Customer has %d transactions exceeding threshold of %d", transactionCount, threshold)
            );
            out.collect(alert);
        } else {
            LOG.info("[ExcessiveTxn] Customer {} has {} transactions - OK", customerId, transactionCount);
        }
    }

    @Override
    public void close() throws Exception {
        super.close();
        LOG.info("[ExcessiveTxn] Function closed");
    }
}
