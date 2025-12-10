package com.alex.fraud.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("Transaction Model Tests")
public class TransactionTest {

    @Test
    @DisplayName("Should parse valid transaction from CSV string")
    public void testValidTransactionParsing() {
        String csvLine = "TXN123,2023-01-01 10:00:00,Paris,CUST001,ACC123,CARD999,100.50";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals("TXN123", t.getTransactionId());
        assertEquals("2023-01-01 10:00:00", t.getTimestamp());
        assertEquals("Paris", t.getCity());
        assertEquals("CUST001", t.getCustomerId());
        assertEquals("ACC123", t.getAccountId());
        assertEquals("CARD999", t.getCardId());
        assertEquals(100.50, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should handle transaction with whitespace in CSV")
    public void testTransactionParsingWithWhitespace() {
        String csvLine = " TXN456 , 2023-01-02 11:00:00 , London , CUST002 , ACC456 , CARD888 , 250.75 ";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals("TXN456", t.getTransactionId());
        assertEquals("2023-01-02 11:00:00", t.getTimestamp());
        assertEquals("London", t.getCity());
        assertEquals("CUST002", t.getCustomerId());
        assertEquals("ACC456", t.getAccountId());
        assertEquals("CARD888", t.getCardId());
        assertEquals(250.75, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should return empty transaction for malformed data with insufficient fields")
    public void testInvalidTransactionParsing() {
        String badLine = "BROKEN_DATA";
        Transaction t = Transaction.fromString(badLine);

        assertNull(t.getTransactionId());
        assertNull(t.getTimestamp());
        assertNull(t.getCity());
    }

    @Test
    @DisplayName("Should return empty transaction for data with less than 7 fields")
    public void testInsufficientFields() {
        String badLine = "TXN001,2023-01-01,Brussels";
        Transaction t = Transaction.fromString(badLine);

        assertNull(t.getTransactionId());
    }

    @Test
    @DisplayName("Should parse transaction with extra fields beyond 7")
    public void testExtraFields() {
        String csvLine = "TXN789,2023-01-03 12:00:00,Paris,CUST003,ACC789,CARD777,500.00,ExtraField1,ExtraField2";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals("TXN789", t.getTransactionId());
        assertEquals("Paris", t.getCity());
        assertEquals(500.00, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should handle zero amount")
    public void testZeroAmount() {
        String csvLine = "TXN100,2023-01-01 10:00:00,Berlin,CUST004,ACC100,CARD666,0.00";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals(0.00, t.getAmount(), 0.001);
        assertEquals("TXN100", t.getTransactionId());
    }

    @Test
    @DisplayName("Should handle negative amount")
    public void testNegativeAmount() {
        String csvLine = "TXN200,2023-01-01 10:00:00,Amsterdam,CUST005,ACC200,CARD555,-50.00";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals(-50.00, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should handle very large amounts")
    public void testLargeAmount() {
        String csvLine = "TXN300,2023-01-01 10:00:00,Vienna,CUST006,ACC300,CARD444,999999.99";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals(999999.99, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should create transaction using constructor")
    public void testConstructor() {
        Transaction t = new Transaction("TXN999", "2023-01-05 14:00:00", "Rome",
                "CUST999", "ACC999", "CARD999", 123.45);

        assertEquals("TXN999", t.getTransactionId());
        assertEquals("2023-01-05 14:00:00", t.getTimestamp());
        assertEquals("Rome", t.getCity());
        assertEquals("CUST999", t.getCustomerId());
        assertEquals("ACC999", t.getAccountId());
        assertEquals("CARD999", t.getCardId());
        assertEquals(123.45, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should create empty transaction using default constructor")
    public void testDefaultConstructor() {
        Transaction t = new Transaction();

        assertNull(t.getTransactionId());
        assertNull(t.getTimestamp());
        assertEquals(0.0, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should set and get all fields correctly")
    public void testSettersAndGetters() {
        Transaction t = new Transaction();

        t.setTransactionId("TXN888");
        t.setTimestamp("2023-01-06 15:00:00");
        t.setCity("Madrid");
        t.setCustomerId("CUST888");
        t.setAccountId("ACC888");
        t.setCardId("CARD888");
        t.setAmount(777.77);

        assertEquals("TXN888", t.getTransactionId());
        assertEquals("2023-01-06 15:00:00", t.getTimestamp());
        assertEquals("Madrid", t.getCity());
        assertEquals("CUST888", t.getCustomerId());
        assertEquals("ACC888", t.getAccountId());
        assertEquals("CARD888", t.getCardId());
        assertEquals(777.77, t.getAmount(), 0.001);
    }

    @Test
    @DisplayName("Should generate correct toString representation")
    public void testToString() {
        Transaction t = new Transaction("TXN111", "2023-01-07 16:00:00", "Brussels",
                "CUST111", "ACC111", "CARD111", 555.55);

        String expected = "TXN111,2023-01-07 16:00:00,Brussels,CUST111,ACC111,CARD111,555.55";
        assertEquals(expected, t.toString());
    }

    @Test
    @DisplayName("Should handle empty string input")
    public void testEmptyString() {
        Transaction t = Transaction.fromString("");

        assertNull(t.getTransactionId());
    }

    @Test
    @DisplayName("Should handle transaction with special characters in city name")
    public void testSpecialCharactersInCity() {
        String csvLine = "TXN222,2023-01-08 17:00:00,Zürich,CUST222,ACC222,CARD222,300.00";
        Transaction t = Transaction.fromString(csvLine);

        assertEquals("Zürich", t.getCity());
        assertEquals("TXN222", t.getTransactionId());
    }
}
