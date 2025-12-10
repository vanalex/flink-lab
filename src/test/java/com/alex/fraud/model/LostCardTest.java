package com.alex.fraud.model;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("LostCard Model Tests")
public class LostCardTest {

    @Test
    @DisplayName("Should create lost card with all parameters")
    public void testLostCardCreation() {
        LostCard card = new LostCard("CARD001", "2023-01-01 10:00:00", "John Doe", "LOST");

        assertEquals("CARD001", card.getId());
        assertEquals("2023-01-01 10:00:00", card.getTimestamp());
        assertEquals("John Doe", card.getName());
        assertEquals("LOST", card.getStatus());
    }

    @Test
    @DisplayName("Should create lost card from CSV string")
    public void testLostCardFromString() {
        String csvLine = "CARD002,2023-01-02 11:00:00,Jane Smith,STOLEN";
        LostCard card = new LostCard(csvLine);

        assertEquals("CARD002", card.getId());
        assertEquals("2023-01-02 11:00:00", card.getTimestamp());
        assertEquals("Jane Smith", card.getName());
        assertEquals("STOLEN", card.getStatus());
    }

    @Test
    @DisplayName("Should handle whitespace in CSV parsing")
    public void testLostCardFromStringWithWhitespace() {
        String csvLine = " CARD003 , 2023-01-03 12:00:00 , Bob Johnson , LOST ";
        LostCard card = new LostCard(csvLine);

        assertEquals("CARD003", card.getId());
        assertEquals("2023-01-03 12:00:00", card.getTimestamp());
        assertEquals("Bob Johnson", card.getName());
        assertEquals("LOST", card.getStatus());
    }

    @Test
    @DisplayName("Should create empty lost card with default constructor")
    public void testDefaultConstructor() {
        LostCard card = new LostCard();

        assertEquals("", card.getId());
        assertEquals("", card.getTimestamp());
        assertEquals("", card.getName());
        assertEquals("", card.getStatus());
    }

    @Test
    @DisplayName("Should return empty values for malformed CSV with insufficient fields")
    public void testInsufficientFields() {
        String csvLine = "CARD004,2023-01-04";
        LostCard card = new LostCard(csvLine);

        assertEquals("", card.getId());
        assertEquals("", card.getTimestamp());
        assertEquals("", card.getName());
        assertEquals("", card.getStatus());
    }

    @Test
    @DisplayName("Should parse CSV with extra fields")
    public void testExtraFields() {
        String csvLine = "CARD005,2023-01-05 13:00:00,Alice Wonder,LOST,ExtraField1,ExtraField2";
        LostCard card = new LostCard(csvLine);

        assertEquals("CARD005", card.getId());
        assertEquals("2023-01-05 13:00:00", card.getTimestamp());
        assertEquals("Alice Wonder", card.getName());
        assertEquals("LOST", card.getStatus());
    }

    @Test
    @DisplayName("Should handle empty string")
    public void testEmptyString() {
        LostCard card = new LostCard("");

        assertEquals("", card.getId());
        assertEquals("", card.getTimestamp());
    }

    @Test
    @DisplayName("Should set and get all fields")
    public void testSettersAndGetters() {
        LostCard card = new LostCard();

        card.setId("CARD999");
        card.setTimestamp("2023-01-10 15:00:00");
        card.setName("Charlie Brown");
        card.setStatus("REPORTED");

        assertEquals("CARD999", card.getId());
        assertEquals("2023-01-10 15:00:00", card.getTimestamp());
        assertEquals("Charlie Brown", card.getName());
        assertEquals("REPORTED", card.getStatus());
    }

    @Test
    @DisplayName("Should generate correct toString representation")
    public void testToString() {
        LostCard card = new LostCard("CARD777", "2023-01-07 14:00:00", "David Lee", "STOLEN");
        String result = card.toString();

        assertTrue(result.contains("LostCard{"));
        assertTrue(result.contains("id='CARD777'"));
        assertTrue(result.contains("timestamp='2023-01-07 14:00:00'"));
        assertTrue(result.contains("name='David Lee'"));
        assertTrue(result.contains("status='STOLEN'"));
    }

    @Test
    @DisplayName("Should handle names with special characters")
    public void testSpecialCharactersInName() {
        String csvLine = "CARD888,2023-01-08 16:00:00,María García,LOST";
        LostCard card = new LostCard(csvLine);

        assertEquals("María García", card.getName());
        assertEquals("CARD888", card.getId());
    }

    @Test
    @DisplayName("Should handle various status values")
    public void testVariousStatuses() {
        LostCard card1 = new LostCard("CARD111", "2023-01-01 10:00:00", "Test User", "LOST");
        assertEquals("LOST", card1.getStatus());

        LostCard card2 = new LostCard("CARD222", "2023-01-01 10:00:00", "Test User", "STOLEN");
        assertEquals("STOLEN", card2.getStatus());

        LostCard card3 = new LostCard("CARD333", "2023-01-01 10:00:00", "Test User", "BLOCKED");
        assertEquals("BLOCKED", card3.getStatus());
    }

    @Test
    @DisplayName("Should handle exactly 4 fields")
    public void testExactlyFourFields() {
        String csvLine = "CARD444,2023-01-04 12:00:00,Test Name,ACTIVE";
        LostCard card = new LostCard(csvLine);

        assertEquals("CARD444", card.getId());
        assertEquals("2023-01-04 12:00:00", card.getTimestamp());
        assertEquals("Test Name", card.getName());
        assertEquals("ACTIVE", card.getStatus());
    }
}
