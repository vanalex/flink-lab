package com.alex.fraud.functions;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.alex.fraud.config.FraudDetectionConfig;
import com.alex.fraud.model.FraudAlert;
import com.alex.fraud.model.Transaction;

import java.io.Serial;

/**
 * Process function to detect frequent city changes within a time window.
 * Follows Flink best practices by being a separate, reusable component.
 */
public class CityChangeProcessFunction extends ProcessWindowFunction<Transaction, FraudAlert, String, TimeWindow> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(CityChangeProcessFunction.class);

    @Override
    public void process(String customerId,
                       Context context,
                       Iterable<Transaction> transactions,
                       Collector<FraudAlert> out) {

        String lastCity = "";
        int cityChangeCount = 0;
        int transactionCount = 0;

        LOG.info("[CityChange] Processing window for customer: {}", customerId);

        for (Transaction transaction : transactions) {
            transactionCount++;
            String city = transaction.getCity().toLowerCase();

            LOG.info("[CityChange] Customer: {}, Transaction #{}, City: {}",
                    customerId, transactionCount, city);

            if (lastCity.isEmpty()) {
                lastCity = city;
                LOG.info("[CityChange] First city set to: {}", city);
            } else if (!city.equals(lastCity)) {
                cityChangeCount++;
                LOG.info("[CityChange] City changed from {} to {}. Change count: {}",
                        lastCity, city, cityChangeCount);
                lastCity = city;
            }

            if (cityChangeCount >= FraudDetectionConfig.CITY_CHANGE_THRESHOLD) {
                LOG.warn("*** ALARM *** [CityChange] Customer {} has {} city changes - FLAGGING TRANSACTION",
                        customerId, cityChangeCount);

                FraudAlert alert = new FraudAlert(
                    FraudAlert.AlertType.FREQUENT_CITY_CHANGE,
                    transaction,
                    String.format("Customer has %d city changes in window", cityChangeCount)
                );
                out.collect(alert);
            }
        }

        LOG.info("[CityChange] Window complete for customer: {}. Total transactions: {}, City changes: {}",
                customerId, transactionCount, cityChangeCount);
    }
}
