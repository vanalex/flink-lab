package com.alex.fraud.functions;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import com.alex.fraud.model.FraudAlert;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@DisplayName("ExcessiveTransactionsFilter Tests")
public class ExcessiveTransactionsFilterTest {

    private ExcessiveTransactionsFilter filter;
    private Collector<FraudAlert> mockCollector;

    @BeforeEach
    public void setUp() throws Exception {
        filter = new ExcessiveTransactionsFilter();
        filter.open(new Configuration());
        mockCollector = Mockito.mock(Collector.class);
    }

    @Test
    @DisplayName("Should trigger alert when transactions exceed threshold")
    public void testExcessiveTransactionsDetected() throws Exception {
        // Execute: 11 transactions (Threshold is 10)
        filter.flatMap(new Tuple2<>("customer_1", 11), mockCollector);

        // Verify that an alert was collected
        verify(mockCollector, times(1)).collect(any(FraudAlert.class));

        // Capture and verify the alert details
        ArgumentCaptor<FraudAlert> alertCaptor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(mockCollector).collect(alertCaptor.capture());

        FraudAlert alert = alertCaptor.getValue();
        assertEquals(FraudAlert.AlertType.EXCESSIVE_TRANSACTIONS, alert.getAlertType());
        assertTrue(alert.getReason().contains("11"));
        assertTrue(alert.getReason().contains("10"));
        assertEquals("customer_1", alert.getTransaction().getCustomerId());
    }

    @Test
    @DisplayName("Should not trigger alert when transactions are at threshold")
    public void testExactlyAtThreshold() throws Exception {
        // Execute: 10 transactions (exactly at threshold)
        filter.flatMap(new Tuple2<>("customer_2", 10), mockCollector);

        // Verify NO alert was collected (threshold is exclusive)
        verify(mockCollector, never()).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should not trigger alert when transactions are below threshold")
    public void testNormalBehavior() throws Exception {
        // Execute: 5 transactions (below threshold)
        filter.flatMap(new Tuple2<>("customer_3", 5), mockCollector);

        // Verify NO alert was collected
        verify(mockCollector, never()).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should not trigger alert for zero transactions")
    public void testZeroTransactions() throws Exception {
        filter.flatMap(new Tuple2<>("customer_4", 0), mockCollector);

        verify(mockCollector, never()).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should not trigger alert for one transaction")
    public void testOneTransaction() throws Exception {
        filter.flatMap(new Tuple2<>("customer_5", 1), mockCollector);

        verify(mockCollector, never()).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should trigger alert for very high transaction count")
    public void testVeryHighTransactionCount() throws Exception {
        filter.flatMap(new Tuple2<>("customer_6", 1000), mockCollector);

        verify(mockCollector, times(1)).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should handle multiple customers independently")
    public void testMultipleCustomers() throws Exception {
        // Customer 1: below threshold
        filter.flatMap(new Tuple2<>("customer_a", 5), mockCollector);

        // Customer 2: above threshold
        filter.flatMap(new Tuple2<>("customer_b", 15), mockCollector);

        // Customer 3: at threshold
        filter.flatMap(new Tuple2<>("customer_c", 10), mockCollector);

        // Customer 4: above threshold
        filter.flatMap(new Tuple2<>("customer_d", 12), mockCollector);

        // Only customer_b and customer_d should trigger alerts
        verify(mockCollector, times(2)).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should trigger alert for exactly threshold + 1")
    public void testThresholdPlusOne() throws Exception {
        filter.flatMap(new Tuple2<>("customer_7", 11), mockCollector);

        verify(mockCollector, times(1)).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should handle customer ID with special characters")
    public void testSpecialCharactersInCustomerId() throws Exception {
        filter.flatMap(new Tuple2<>("customer-123_ABC", 15), mockCollector);

        ArgumentCaptor<FraudAlert> alertCaptor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(mockCollector).collect(alertCaptor.capture());

        assertEquals("customer-123_ABC", alertCaptor.getValue().getTransaction().getCustomerId());
    }

    @Test
    @DisplayName("Should handle empty customer ID")
    public void testEmptyCustomerId() throws Exception {
        filter.flatMap(new Tuple2<>("", 15), mockCollector);

        ArgumentCaptor<FraudAlert> alertCaptor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(mockCollector).collect(alertCaptor.capture());

        assertEquals("", alertCaptor.getValue().getTransaction().getCustomerId());
    }

    @Test
    @DisplayName("Should handle very long customer ID")
    public void testVeryLongCustomerId() throws Exception {
        String longId = "CUSTOMER_" + "X".repeat(1000);
        filter.flatMap(new Tuple2<>(longId, 15), mockCollector);

        ArgumentCaptor<FraudAlert> alertCaptor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(mockCollector).collect(alertCaptor.capture());

        assertEquals(longId, alertCaptor.getValue().getTransaction().getCustomerId());
    }

    @Test
    @DisplayName("Should set alert timestamp")
    public void testAlertTimestamp() throws Exception {
        long beforeTest = System.currentTimeMillis();

        filter.flatMap(new Tuple2<>("customer_8", 20), mockCollector);

        long afterTest = System.currentTimeMillis();

        ArgumentCaptor<FraudAlert> alertCaptor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(mockCollector).collect(alertCaptor.capture());

        FraudAlert alert = alertCaptor.getValue();
        assertTrue(alert.getAlertTimestamp() >= beforeTest);
        assertTrue(alert.getAlertTimestamp() <= afterTest);
    }

    @Test
    @DisplayName("Should handle boundary value at threshold minus one")
    public void testThresholdMinusOne() throws Exception {
        filter.flatMap(new Tuple2<>("customer_9", 9), mockCollector);

        verify(mockCollector, never()).collect(any(FraudAlert.class));
    }

    @Test
    @DisplayName("Should verify alert reason contains correct information")
    public void testAlertReasonContent() throws Exception {
        filter.flatMap(new Tuple2<>("customer_10", 25), mockCollector);

        ArgumentCaptor<FraudAlert> alertCaptor = ArgumentCaptor.forClass(FraudAlert.class);
        verify(mockCollector).collect(alertCaptor.capture());

        FraudAlert alert = alertCaptor.getValue();
        String reason = alert.getReason();

        assertTrue(reason.contains("25"), "Reason should contain transaction count");
        assertTrue(reason.contains("10"), "Reason should contain threshold");
        assertTrue(reason.toLowerCase().contains("customer"), "Reason should mention customer");
    }

    @Test
    @DisplayName("Should handle negative transaction count gracefully")
    public void testNegativeTransactionCount() throws Exception {
        filter.flatMap(new Tuple2<>("customer_11", -5), mockCollector);

        // Negative values shouldn't trigger alert
        verify(mockCollector, never()).collect(any(FraudAlert.class));
    }
}
