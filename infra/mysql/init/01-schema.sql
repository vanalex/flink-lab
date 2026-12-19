-- Runs once, when the mysql-data volume is empty.
-- Re-run from scratch with: docker compose down -v && docker compose up -d

USE test;

-- Sink table for flink-learning-connectors-mysql (SinkToMySQL / Student model).
CREATE TABLE IF NOT EXISTS Student (
    id       INT          NOT NULL,
    name     VARCHAR(64)  NOT NULL,
    password VARCHAR(64)  NOT NULL,
    age      INT          NOT NULL,
    PRIMARY KEY (id)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4;

-- Least-privilege user for Flink CDC (MySQL source).
CREATE USER IF NOT EXISTS 'flink_cdc'@'%' IDENTIFIED BY 'flink_cdc';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'flink_cdc'@'%';
FLUSH PRIVILEGES;
