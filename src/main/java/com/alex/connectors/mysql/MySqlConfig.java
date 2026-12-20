package com.alex.connectors.mysql;

import java.io.Serializable;

/**
 * Connection settings for {@link SinkToMySQL}. Defaults match the {@code mysql} service in docker-compose.yml.
 * Serializable because the sink, and this config inside it, is shipped to every parallel task.
 */
public class MySqlConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String DEFAULT_URL = "jdbc:mysql://localhost:3307/test?rewriteBatchedStatements=true";
    public static final String DEFAULT_USER = "root";
    public static final String DEFAULT_PASSWORD = "root123456";

    private final String url;
    private final String user;
    private final String password;

    public MySqlConfig(String url, String user, String password) {
        this.url = url;
        this.user = user;
        this.password = password;
    }

    public static MySqlConfig defaults() {
        return new MySqlConfig(DEFAULT_URL, DEFAULT_USER, DEFAULT_PASSWORD);
    }

    public String getUrl() {
        return url;
    }

    public String getUser() {
        return user;
    }

    public String getPassword() {
        return password;
    }
}
