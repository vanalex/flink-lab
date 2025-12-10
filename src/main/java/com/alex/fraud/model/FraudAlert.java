package com.alex.fraud.model;

import java.io.Serial;
import java.io.Serializable;

/**
 * POJO class representing a fraud alert.
 * Must be serializable for Flink processing.
 */
public class FraudAlert implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    public enum AlertType {
        ALARMED_CUSTOMER,
        LOST_CARD,
        EXCESSIVE_TRANSACTIONS,
        FREQUENT_CITY_CHANGE
    }

    private AlertType alertType;
    private Transaction transaction;
    private String reason;
    private long alertTimestamp;

    // Default constructor required by Flink
    public FraudAlert() {
    }

    public FraudAlert(AlertType alertType, Transaction transaction, String reason) {
        this.alertType = alertType;
        this.transaction = transaction;
        this.reason = reason;
        this.alertTimestamp = System.currentTimeMillis();
    }

    // Getters and setters required for Flink POJO
    public AlertType getAlertType() {
        return alertType;
    }

    public void setAlertType(AlertType alertType) {
        this.alertType = alertType;
    }

    public Transaction getTransaction() {
        return transaction;
    }

    public void setTransaction(Transaction transaction) {
        this.transaction = transaction;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public long getAlertTimestamp() {
        return alertTimestamp;
    }

    public void setAlertTimestamp(long alertTimestamp) {
        this.alertTimestamp = alertTimestamp;
    }

    @Override
    public String toString() {
        return "FraudAlert{" +
                "type=" + alertType +
                ", reason='" + reason + '\'' +
                ", transaction=" + transaction +
                ", alertTimestamp=" + alertTimestamp +
                '}';
    }
}
