package com.alex.fraud.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.BeforeEach;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("FraudAlert Model Tests")
public class FraudAlertTest {

    private Transaction sampleTransaction;

    @BeforeEach
    public void setUp() {
        sampleTransaction = new Transaction("TXN001", "2023-01-01 10:00:00", "New York",
                "CUST001", "ACC001", "CARD001", 100.00);
    }

    @Test
    @DisplayName("Should create fraud alert with all parameters")
    public void testFraudAlertCreation() {
        FraudAlert alert = new FraudAlert(
                FraudAlert.AlertType.LOST_CARD,
                sampleTransaction,
                "Card reported as lost"
        );

        assertEquals(FraudAlert.AlertType.LOST_CARD, alert.getAlertType());
        assertEquals(sampleTransaction, alert.getTransaction());
        assertEquals("Card reported as lost", alert.getReason());
        assertTrue(alert.getAlertTimestamp() > 0);
    }

    @Test
    @DisplayName("Should create alert with default constructor")
    public void testDefaultConstructor() {
        FraudAlert alert = new FraudAlert();

        assertNull(alert.getAlertType());
        assertNull(alert.getTransaction());
        assertNull(alert.getReason());
        assertEquals(0, alert.getAlertTimestamp());
    }

    @Test
    @DisplayName("Should set and get all alert types")
    public void testAllAlertTypes() {
        FraudAlert alert = new FraudAlert();

        alert.setAlertType(FraudAlert.AlertType.ALARMED_CUSTOMER);
        assertEquals(FraudAlert.AlertType.ALARMED_CUSTOMER, alert.getAlertType());

        alert.setAlertType(FraudAlert.AlertType.LOST_CARD);
        assertEquals(FraudAlert.AlertType.LOST_CARD, alert.getAlertType());

        alert.setAlertType(FraudAlert.AlertType.EXCESSIVE_TRANSACTIONS);
        assertEquals(FraudAlert.AlertType.EXCESSIVE_TRANSACTIONS, alert.getAlertType());

        alert.setAlertType(FraudAlert.AlertType.FREQUENT_CITY_CHANGE);
        assertEquals(FraudAlert.AlertType.FREQUENT_CITY_CHANGE, alert.getAlertType());
    }

    @Test
    @DisplayName("Should set and get transaction")
    public void testSetTransaction() {
        FraudAlert alert = new FraudAlert();
        alert.setTransaction(sampleTransaction);

        assertEquals(sampleTransaction, alert.getTransaction());
        assertEquals("TXN001", alert.getTransaction().getTransactionId());
    }

    @Test
    @DisplayName("Should set and get reason")
    public void testSetReason() {
        FraudAlert alert = new FraudAlert();
        String reason = "Multiple transactions detected in short time";
        alert.setReason(reason);

        assertEquals(reason, alert.getReason());
    }

    @Test
    @DisplayName("Should set and get alert timestamp")
    public void testSetAlertTimestamp() {
        FraudAlert alert = new FraudAlert();
        long timestamp = System.currentTimeMillis();
        alert.setAlertTimestamp(timestamp);

        assertEquals(timestamp, alert.getAlertTimestamp());
    }

    @Test
    @DisplayName("Should generate correct toString representation")
    public void testToString() {
        FraudAlert alert = new FraudAlert(
                FraudAlert.AlertType.EXCESSIVE_TRANSACTIONS,
                sampleTransaction,
                "Too many transactions"
        );

        String result = alert.toString();

        assertTrue(result.contains("FraudAlert{"));
        assertTrue(result.contains("type=EXCESSIVE_TRANSACTIONS"));
        assertTrue(result.contains("reason='Too many transactions'"));
        assertTrue(result.contains("transaction="));
        assertTrue(result.contains("alertTimestamp="));
    }

    @Test
    @DisplayName("Should handle null transaction in alert")
    public void testNullTransaction() {
        FraudAlert alert = new FraudAlert(
                FraudAlert.AlertType.ALARMED_CUSTOMER,
                null,
                "Customer flagged"
        );

        assertEquals(FraudAlert.AlertType.ALARMED_CUSTOMER, alert.getAlertType());
        assertNull(alert.getTransaction());
        assertEquals("Customer flagged", alert.getReason());
    }

    @Test
    @DisplayName("Should handle empty reason string")
    public void testEmptyReason() {
        FraudAlert alert = new FraudAlert(
                FraudAlert.AlertType.LOST_CARD,
                sampleTransaction,
                ""
        );

        assertEquals("", alert.getReason());
    }

    @Test
    @DisplayName("Should auto-set timestamp on creation")
    public void testAutoTimestamp() {
        long beforeCreation = System.currentTimeMillis();
        FraudAlert alert = new FraudAlert(
                FraudAlert.AlertType.FREQUENT_CITY_CHANGE,
                sampleTransaction,
                "City changed too frequently"
        );
        long afterCreation = System.currentTimeMillis();

        assertTrue(alert.getAlertTimestamp() >= beforeCreation);
        assertTrue(alert.getAlertTimestamp() <= afterCreation);
    }
}
