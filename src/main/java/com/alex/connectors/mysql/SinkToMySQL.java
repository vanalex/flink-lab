package com.alex.connectors.mysql;

import com.alex.connectors.mysql.model.Student;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serial;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

/**
 * Hand-written sink that writes each batch of students to MySQL in one JDBC batch and one transaction.
 *
 * <p>Lifecycle of a {@link RichSinkFunction}: {@code open()} runs once per parallel task (open the
 * connection and prepare the statement), {@code invoke()} runs once per element (here, one window's list),
 * {@code close()} runs on shutdown or failure.
 *
 * <p>The statement is an upsert keyed on {@code id}. Without checkpointing, or after a restart from a
 * checkpoint, Flink can deliver the same records again (at-least-once); an upsert makes a replay harmless,
 * where the plain INSERT of the original example would fail on the duplicate primary key.
 */
public class SinkToMySQL extends RichSinkFunction<List<Student>> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(SinkToMySQL.class);

    static final String UPSERT_SQL =
            "INSERT INTO Student (id, name, password, age) VALUES (?, ?, ?, ?) "
                    + "ON DUPLICATE KEY UPDATE name = VALUES(name), password = VALUES(password), age = VALUES(age)";

    private final MySqlConfig config;

    // Not serializable: created in open() on the task, never shipped with the job graph.
    private transient Connection connection;
    private transient PreparedStatement statement;

    public SinkToMySQL(MySqlConfig config) {
        this.config = config;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        // Fail fast: if MySQL is unreachable the job fails and Flink's restart strategy decides what next,
        // instead of the original's behaviour of logging the error and silently dropping every batch.
        connection = DriverManager.getConnection(config.getUrl(), config.getUser(), config.getPassword());
        connection.setAutoCommit(false);
        statement = connection.prepareStatement(UPSERT_SQL);
        LOG.info("Connected to {} (subtask {})", config.getUrl(), getRuntimeContext().getIndexOfThisSubtask());
    }

    @Override
    public void invoke(List<Student> students, Context context) throws Exception {
        if (students.isEmpty()) {
            return;
        }
        try {
            for (Student s : students) {
                statement.setInt(1, s.id);
                statement.setString(2, s.name);
                statement.setString(3, s.password);
                statement.setInt(4, s.age);
                statement.addBatch();
            }
            statement.executeBatch();
            connection.commit();
            LOG.info("Upserted {} students into MySQL", students.size());
        } catch (SQLException e) {
            try {
                statement.clearBatch();
                connection.rollback();
            } catch (SQLException rollbackError) {
                e.addSuppressed(rollbackError);
            }
            throw e;
        }
    }

    @Override
    public void close() throws Exception {
        // Statement before connection, and each in its own try so one failure doesn't leak the other.
        try {
            if (statement != null) {
                statement.close();
            }
        } finally {
            if (connection != null) {
                connection.close();
            }
            super.close();
        }
    }
}
