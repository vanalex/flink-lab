package com.alex.fraud.config;

import org.apache.flink.streaming.api.windowing.time.Time;

/**
 * Configuration class for fraud detection parameters.
 * Centralizes all configuration constants following Flink best practices.
 */
public class FraudDetectionConfig {

    // File paths
    public static final String LOST_CARDS_PATH = "src/main/resources/lost_cards.txt";
    public static final String ALARMED_CUSTOMERS_PATH = "src/main/resources/alarmed_cust.txt";
    public static final String OUTPUT_PATH = "/Users/alex/javaws/flink-lab/flink-lab/flagged_transaction";

    // Socket connection
    public static final String SOCKET_HOST = "localhost";
    public static final int SOCKET_PORT = 9090;

    // Window configurations
    public static final Time TRANSACTION_WINDOW_TIME = Time.seconds(10);
    public static final Time CITY_CHANGE_WINDOW_TIME = Time.seconds(10);

    // Thresholds
    public static final int EXCESSIVE_TRANSACTION_THRESHOLD = 10;
    public static final int CITY_CHANGE_THRESHOLD = 2;

    // State descriptor names
    public static final String ALARMED_CUSTOMERS_STATE = "alarmed_customers";
    public static final String LOST_CARDS_STATE = "lost_cards";

    // Encoding
    public static final String CHARSET_UTF8 = "UTF-8";

    // Job name
    public static final String JOB_NAME = "Bank Fraud Detection";

    private FraudDetectionConfig() {
        // Private constructor to prevent instantiation
    }
}
