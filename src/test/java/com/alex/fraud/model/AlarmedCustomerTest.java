package com.alex.fraud.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("AlarmedCustomer Model Tests")
public class AlarmedCustomerTest {

    @Test
    @DisplayName("Should create alarmed customer with all parameters")
    public void testAlarmedCustomerCreation() {
        AlarmedCustomer customer = new AlarmedCustomer("CUST001", "ACC001");

        assertEquals("CUST001", customer.getId());
        assertEquals("ACC001", customer.getAccount());
    }

    @Test
    @DisplayName("Should create alarmed customer from CSV string")
    public void testAlarmedCustomerFromString() {
        String csvLine = "CUST002,ACC002";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("CUST002", customer.getId());
        assertEquals("ACC002", customer.getAccount());
    }

    @Test
    @DisplayName("Should handle whitespace in CSV parsing")
    public void testAlarmedCustomerFromStringWithWhitespace() {
        String csvLine = " CUST003 , ACC003 ";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("CUST003", customer.getId());
        assertEquals("ACC003", customer.getAccount());
    }

    @Test
    @DisplayName("Should create empty alarmed customer with default constructor")
    public void testDefaultConstructor() {
        AlarmedCustomer customer = new AlarmedCustomer();

        assertEquals("", customer.getId());
        assertEquals("", customer.getAccount());
    }

    @Test
    @DisplayName("Should return empty values for malformed CSV with insufficient fields")
    public void testInsufficientFields() {
        String csvLine = "CUST004";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("", customer.getId());
        assertEquals("", customer.getAccount());
    }

    @Test
    @DisplayName("Should parse CSV with extra fields")
    public void testExtraFields() {
        String csvLine = "CUST005,ACC005,ExtraField1,ExtraField2,ExtraField3";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("CUST005", customer.getId());
        assertEquals("ACC005", customer.getAccount());
    }

    @Test
    @DisplayName("Should handle empty string")
    public void testEmptyString() {
        AlarmedCustomer customer = new AlarmedCustomer("");

        assertEquals("", customer.getId());
        assertEquals("", customer.getAccount());
    }

    @Test
    @DisplayName("Should set and get all fields")
    public void testSettersAndGetters() {
        AlarmedCustomer customer = new AlarmedCustomer();

        customer.setId("CUST999");
        customer.setAccount("ACC999");

        assertEquals("CUST999", customer.getId());
        assertEquals("ACC999", customer.getAccount());
    }

    @Test
    @DisplayName("Should generate correct toString representation")
    public void testToString() {
        AlarmedCustomer customer = new AlarmedCustomer("CUST777", "ACC777");
        String result = customer.toString();

        assertTrue(result.contains("AlarmedCustomer{"));
        assertTrue(result.contains("id='CUST777'"));
        assertTrue(result.contains("account='ACC777'"));
    }

    @Test
    @DisplayName("Should handle IDs with special characters")
    public void testSpecialCharactersInId() {
        String csvLine = "CUST-001-A,ACC_001_B";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("CUST-001-A", customer.getId());
        assertEquals("ACC_001_B", customer.getAccount());
    }

    @Test
    @DisplayName("Should handle exactly 2 fields")
    public void testExactlyTwoFields() {
        String csvLine = "CUST888,ACC888";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("CUST888", customer.getId());
        assertEquals("ACC888", customer.getAccount());
    }

    @Test
    @DisplayName("Should handle numeric IDs")
    public void testNumericIds() {
        AlarmedCustomer customer = new AlarmedCustomer("123456", "789012");

        assertEquals("123456", customer.getId());
        assertEquals("789012", customer.getAccount());
    }

    @Test
    @DisplayName("Should handle single character in CSV with comma")
    public void testSingleCharacterFields() {
        String csvLine = "A,B";
        AlarmedCustomer customer = new AlarmedCustomer(csvLine);

        assertEquals("A", customer.getId());
        assertEquals("B", customer.getAccount());
    }

    @Test
    @DisplayName("Should handle empty account field")
    public void testEmptyAccountField() {
        AlarmedCustomer customer = new AlarmedCustomer();
        customer.setId("CUST111");
        customer.setAccount("");

        assertEquals("CUST111", customer.getId());
        assertEquals("", customer.getAccount());
    }
}
