package com.alex.fraud.model;

import java.io.Serial;
import java.io.Serializable;

/**
 * POJO class representing a bank transaction.
 * Must be serializable for Flink processing.
 */
public class Transaction implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String transactionId;
    private String timestamp;
    private String city;
    private String customerId;
    private String accountId;
    private String cardId;
    private double amount;

    // Default constructor required by Flink
    public Transaction() {
    }

    public Transaction(String transactionId, String timestamp, String city,
                      String customerId, String accountId, String cardId, double amount) {
        this.transactionId = transactionId;
        this.timestamp = timestamp;
        this.city = city;
        this.customerId = customerId;
        this.accountId = accountId;
        this.cardId = cardId;
        this.amount = amount;
    }

    /**
     * Parse transaction from CSV string.
     * Expected format: transactionId,timestamp,city,customerId,accountId,cardId,amount
     */
    public static Transaction fromString(String data) {
        String[] fields = data.split(",");
        if (fields.length >= 7) {
            return new Transaction(
                fields[0].trim(),
                fields[1].trim(),
                fields[2].trim(),
                fields[3].trim(),
                fields[4].trim(),
                fields[5].trim(),
                Double.parseDouble(fields[6].trim())
            );
        }
        return new Transaction();
    }

    // Getters and setters required for Flink POJO
    public String getTransactionId() {
        return transactionId;
    }

    public void setTransactionId(String transactionId) {
        this.transactionId = transactionId;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public String getCity() {
        return city;
    }

    public void setCity(String city) {
        this.city = city;
    }

    public String getCustomerId() {
        return customerId;
    }

    public void setCustomerId(String customerId) {
        this.customerId = customerId;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public String getCardId() {
        return cardId;
    }

    public void setCardId(String cardId) {
        this.cardId = cardId;
    }

    public double getAmount() {
        return amount;
    }

    public void setAmount(double amount) {
        this.amount = amount;
    }

    @Override
    public String toString() {
        return transactionId + "," + timestamp + "," + city + "," +
               customerId + "," + accountId + "," + cardId + "," + amount;
    }
}
