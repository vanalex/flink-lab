package com.alex.fraud.model;

import java.io.Serial;
import java.io.Serializable;

/**
 * POJO class representing an alarmed customer in the fraud detection system.
 * Must be serializable for Flink state management.
 */
public class AlarmedCustomer implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String id;
    private String account;

    // Default constructor required by Flink
    public AlarmedCustomer() {
        this.id = "";
        this.account = "";
    }

    public AlarmedCustomer(String id, String account) {
        this.id = id;
        this.account = account;
    }

    public AlarmedCustomer(String data) {
        String[] words = data.split(",");
        if (words.length >= 2) {
            this.id = words[0].trim();
            this.account = words[1].trim();
        } else {
            this.id = "";
            this.account = "";
        }
    }

    // Getters and setters required for Flink POJO
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getAccount() {
        return account;
    }

    public void setAccount(String account) {
        this.account = account;
    }

    @Override
    public String toString() {
        return "AlarmedCustomer{" +
                "id='" + id + '\'' +
                ", account='" + account + '\'' +
                '}';
    }
}
