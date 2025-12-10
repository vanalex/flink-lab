package com.alex.fraud.model;

import java.io.Serial;
import java.io.Serializable;

/**
 * POJO class representing a lost card in the fraud detection system.
 * Must be serializable for Flink state management.
 */
public class LostCard implements Serializable {

    @Serial
    private static final long serialVersionUID = 1L;

    private String id;
    private String timestamp;
    private String name;
    private String status;

    // Default constructor required by Flink
    public LostCard() {
        this.id = "";
        this.timestamp = "";
        this.name = "";
        this.status = "";
    }

    public LostCard(String id, String timestamp, String name, String status) {
        this.id = id;
        this.timestamp = timestamp;
        this.name = name;
        this.status = status;
    }

    public LostCard(String data) {
        String[] words = data.split(",");
        if (words.length >= 4) {
            this.id = words[0].trim();
            this.timestamp = words[1].trim();
            this.name = words[2].trim();
            this.status = words[3].trim();
        } else {
            this.id = "";
            this.timestamp = "";
            this.name = "";
            this.status = "";
        }
    }

    // Getters and setters required for Flink POJO
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    @Override
    public String toString() {
        return "LostCard{" +
                "id='" + id + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", name='" + name + '\'' +
                ", status='" + status + '\'' +
                '}';
    }
}