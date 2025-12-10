package com.alex.fraud.functions;

import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.alex.fraud.model.AlarmedCustomer;
import com.alex.fraud.model.FraudAlert;
import com.alex.fraud.model.Transaction;

import java.util.Map;

/**
 * Broadcast process function to check transactions against alarmed customers.
 * Follows Flink best practices for broadcast state management.
 */
public class AlarmedCustomerCheckFunction extends KeyedBroadcastProcessFunction<String, Transaction, AlarmedCustomer, FraudAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AlarmedCustomerCheckFunction.class);

    private final MapStateDescriptor<String, AlarmedCustomer> stateDescriptor;

    public AlarmedCustomerCheckFunction(MapStateDescriptor<String, AlarmedCustomer> stateDescriptor) {
        this.stateDescriptor = stateDescriptor;
    }

    @Override
    public void processElement(Transaction transaction,
                              ReadOnlyContext ctx,
                              Collector<FraudAlert> out) throws Exception {

        String customerId = transaction.getCustomerId();
        LOG.info("[AlarmedCust] Checking transaction for customer: {}", customerId);

        int alarmedCustCount = 0;
        for (Map.Entry<String, AlarmedCustomer> custEntry : ctx.getBroadcastState(stateDescriptor).immutableEntries()) {
            alarmedCustCount++;
            String alarmedCustId = custEntry.getKey();

            if (customerId.equals(alarmedCustId)) {
                LOG.warn("*** ALARM *** [AlarmedCust] Transaction from ALARMED customer: {} - FLAGGING", alarmedCustId);

                FraudAlert alert = new FraudAlert(
                    FraudAlert.AlertType.ALARMED_CUSTOMER,
                    transaction,
                    String.format("Transaction by alarmed customer: %s", alarmedCustId)
                );
                out.collect(alert);
                return;
            }
        }

        LOG.info("[AlarmedCust] Customer {} checked against {} alarmed customers - OK",
                customerId, alarmedCustCount);
    }

    @Override
    public void processBroadcastElement(AlarmedCustomer customer,
                                       Context ctx,
                                       Collector<FraudAlert> out) throws Exception {

        LOG.info("[AlarmedCust] Adding to broadcast state: {}", customer.getId());
        ctx.getBroadcastState(stateDescriptor).put(customer.getId(), customer);
        LOG.info("[AlarmedCust] Broadcast state updated. Customer {} is now flagged", customer.getId());
    }
}
