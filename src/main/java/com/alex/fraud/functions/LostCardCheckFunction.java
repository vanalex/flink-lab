package com.alex.fraud.functions;

import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.alex.fraud.model.FraudAlert;
import com.alex.fraud.model.LostCard;
import com.alex.fraud.model.Transaction;

import java.io.Serial;
import java.util.Map;

/**
 * Broadcast process function to check transactions against lost cards.
 * Follows Flink best practices for broadcast state management.
 */
public class LostCardCheckFunction extends KeyedBroadcastProcessFunction<String, Transaction, LostCard, FraudAlert> {

    @Serial
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(LostCardCheckFunction.class);

    private final MapStateDescriptor<String, LostCard> stateDescriptor;

    public LostCardCheckFunction(MapStateDescriptor<String, LostCard> stateDescriptor) {
        this.stateDescriptor = stateDescriptor;
    }

    @Override
    public void processElement(Transaction transaction,
                              ReadOnlyContext ctx,
                              Collector<FraudAlert> out) throws Exception {

        String cardId = transaction.getCardId();
        LOG.info("[LostCard] Checking transaction with card: {}", cardId);

        int lostCardCount = 0;
        for (Map.Entry<String, LostCard> cardEntry : ctx.getBroadcastState(stateDescriptor).immutableEntries()) {
            lostCardCount++;
            String lostCardId = cardEntry.getKey();

            if (cardId.equals(lostCardId)) {
                LOG.warn("*** ALARM *** [LostCard] Transaction using LOST card: {} - FLAGGING", lostCardId);

                FraudAlert alert = new FraudAlert(
                    FraudAlert.AlertType.LOST_CARD,
                    transaction,
                    String.format("Transaction using lost card: %s", lostCardId)
                );
                out.collect(alert);
                return;
            }
        }

        LOG.info("[LostCard] Card {} checked against {} lost cards - OK", cardId, lostCardCount);
    }

    @Override
    public void processBroadcastElement(LostCard card,
                                       Context ctx,
                                       Collector<FraudAlert> out) throws Exception {

        LOG.info("[LostCard] Adding to broadcast state: {}", card.getId());
        ctx.getBroadcastState(stateDescriptor).put(card.getId(), card);
        LOG.info("[LostCard] Broadcast state updated. Card {} is now flagged as lost", card.getId());
    }
}
