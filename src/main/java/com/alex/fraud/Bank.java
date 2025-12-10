package com.alex.fraud;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringEncoder;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.BasicTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.DefaultRollingPolicy;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import com.alex.fraud.model.AlarmedCustomer;

import java.util.Map;
import java.net.URI;
import com.esotericsoftware.kryo.serializers.JavaSerializer;
import com.alex.fraud.model.LostCard;

public class Bank {
  private static final Logger LOG = LoggerFactory.getLogger(Bank.class);

  public static final MapStateDescriptor < String, AlarmedCustomer> alarmedCustStateDescriptor =
    new MapStateDescriptor < String, AlarmedCustomer> ("alarmed_customers", BasicTypeInfo.STRING_TYPE_INFO, Types.POJO(AlarmedCustomer.class));

  public static final MapStateDescriptor < String, LostCard> lostCardStateDescriptor =
    new MapStateDescriptor < String, LostCard > ("lost_cards", BasicTypeInfo.STRING_TYPE_INFO, Types.POJO(LostCard.class));

  public static void main(String[] args) throws Exception {
    LOG.info("Starting Bank Fraud Detection Job");
    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

    // Register JavaSerializer for URI to avoid Java 17+ reflection access issues
    env.getConfig().registerTypeWithKryoSerializer(URI.class, JavaSerializer.class);

    // Disable closure cleaner to prevent Java 17+ InaccessibleObjectException
    env.getConfig().disableClosureCleaner();
    LOG.info("StreamExecutionEnvironment initialized");

    // Update the paths to read from resources directory
    String lostCardsPath = "src/main/resources/lost_cards.txt";
    String alarmedCustPath = "src/main/resources/alarmed_cust.txt";

    LOG.info("Reading alarmed customers from file: {}", alarmedCustPath);
    DataStream <AlarmedCustomer> alarmedCustomers = env.readTextFile(alarmedCustPath)
      .map(new MapFunction < String, AlarmedCustomer> () {
        public AlarmedCustomer map(String value) {
          LOG.info("Loaded alarmed customer: {}", value);
          return new AlarmedCustomer(value);
        }
      });
    // broadcast alarmed customer data
    BroadcastStream <AlarmedCustomer> alarmedCustBroadcast = alarmedCustomers.broadcast(alarmedCustStateDescriptor);
    LOG.info("Alarmed customers broadcast stream created");

    LOG.info("Reading lost cards from file: {}", lostCardsPath);
    DataStream < LostCard > lostCards = env.readTextFile(lostCardsPath)
      .map(new MapFunction < String, LostCard > () {
        public LostCard map(String value) {
          LOG.info("Loaded lost card: {}", value);
          return new LostCard(value);
        }
      });

    // broadcast lost card data
    BroadcastStream < LostCard > lostCardBroadcast = lostCards.broadcast(lostCardStateDescriptor);
    LOG.info("Lost cards broadcast stream created");

    // transaction data keyed by customer_id
    LOG.info("Connecting to socket stream on localhost:9090 for transaction data");
    DataStream < Tuple2 < String, String >> data = env.socketTextStream("localhost", 9090)
      .map(new MapFunction < String, Tuple2 < String, String >> () {
        public Tuple2 < String, String > map(String value) {
          LOG.info(">>> Received transaction: {}", value);
          String[] words = value.split(",");
          String customerId = words[3];
          LOG.info(">>> Transaction mapped to customer_id: {}", customerId);
          return new Tuple2 < String, String > (customerId, value); //{(id_347hfx) (HFXR347924,2018-06-14 23:32:23,Chandigarh,id_347hfx,hf98678167,123302773033,774
        }
      });

    // (1) Check against alarmed customers
    LOG.info("Setting up alarmed customer check");
    DataStream < Tuple2 < String, String >> alarmedCustTransactions = data
      .keyBy(t -> t.f0)
      .connect(alarmedCustBroadcast)
      .process(new AlarmedCustCheck());

    // (2) Check against lost cards
    LOG.info("Setting up lost card check");
    DataStream < Tuple2 < String, String >> lostCardTransactions = data
      .keyBy(t -> t.f0)
      .connect(lostCardBroadcast)
      .process(new LostCardCheck());

    LOG.info("Setting up excessive transactions check (>10 transactions)");
    DataStream < Tuple2 < String, String >> excessiveTransactions = data
      // (3) More than 10 transactions check
      .map(new MapFunction < Tuple2 < String, String > , Tuple3 < String, String, Integer >> () {
        public Tuple3 < String, String, Integer > map(Tuple2 < String, String > value) {
          return new Tuple3 < String, String, Integer > (value.f0, value.f1, 1);
        }
      })
      .keyBy(t -> t.f0)
      .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
      .sum(2)
      .flatMap(new FilterAndMapMoreThan10());

    LOG.info("Setting up frequent city change check");
    DataStream < Tuple2 < String, String >> freqCityChangeTransactions = data
      //.keyBy(t -> t.f0)
      .keyBy(new KeySelector < Tuple2 < String, String > , String > () {
        public String getKey(Tuple2 < String, String > value) {
          return value.f0;
        }
      })
      .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
      .process(new Citychange());

    LOG.info("Unioning all flagged transactions");
    DataStream < Tuple2 < String, String >> AllFlaggedTxn =
      alarmedCustTransactions.union(lostCardTransactions, excessiveTransactions, freqCityChangeTransactions);

    LOG.info("Setting up console output for flagged transactions");
    AllFlaggedTxn.print();

    LOG.info("Setting up file sink for flagged transactions");
    AllFlaggedTxn.addSink(StreamingFileSink
      .forRowFormat(new Path("/Users/alex/javaws/flink-lab/flink-lab/flagged_transaction"),
        new SimpleStringEncoder < Tuple2 < String, String >> ("UTF-8"))
      .withRollingPolicy(DefaultRollingPolicy.builder().build())
      .build());
    // execute program
    LOG.info("Starting job execution: Streaming Bank");
    env.execute("Streaming Bank");
    LOG.info("Job completed successfully");
  }

  public static class Citychange extends ProcessWindowFunction < Tuple2 < String, String > , Tuple2 < String, String > , String, TimeWindow > {
    private static final Logger LOG = LoggerFactory.getLogger(Citychange.class);

    public void process(String key, Context context, Iterable < Tuple2 < String, String >> input, Collector < Tuple2 < String, String >> out) {
      String lastCity = "";
      int changeCount = 0;
      int transactionCount = 0;
      LOG.info("[CityChange] Processing window for customer: {}", key);

      for (Tuple2 < String, String > element: input) {
        transactionCount++;
        String city = element.f1.split(",")[2].toLowerCase();
        LOG.info("[CityChange] Customer: {}, Transaction #{}, City: {}", key, transactionCount, city);

        if (lastCity.isEmpty()) {
          lastCity = city;
          LOG.info("[CityChange] First city set to: {}", city);
        } else {
          if (!city.equals(lastCity)) {
            changeCount += 1;
            LOG.info("[CityChange] City changed from {} to {}. Change count: {}", lastCity, city, changeCount);
            lastCity = city;
          }
        }

        if (changeCount >= 2) {
          LOG.warn("*** ALARM *** [CityChange] Customer {} has {} city changes - FLAGGING TRANSACTION", key, changeCount);
          out.collect(new Tuple2 < String, String > ("__ALARM__", element.toString() + " marked for FREQUENT city changes"));
        }
      }
      LOG.info("[CityChange] Window complete for customer: {}. Total transactions: {}, City changes: {}", key, transactionCount, changeCount);
    }
  }

  public static class FilterAndMapMoreThan10 implements FlatMapFunction < Tuple3 < String, String, Integer > , Tuple2 < String, String >> {
    private static final Logger LOG = LoggerFactory.getLogger(FilterAndMapMoreThan10.class);

    public void flatMap(Tuple3 < String, String, Integer > value, Collector < Tuple2 < String, String >> out) {
      LOG.info("[ExcessiveTxn] Customer: {}, Transaction count: {}", value.f0, value.f2);
      if (value.f2 > 10) {
        LOG.warn("*** ALARM *** [ExcessiveTxn] Customer {} has {} transactions (>10) - FLAGGING", value.f0, value.f2);
        out.collect(new Tuple2 < String, String > ("__ALARM__", value + " marked for >10 TXNs"));
      } else {
        LOG.info("[ExcessiveTxn] Customer {} has {} transactions - OK", value.f0, value.f2);
      }
    }
  }

  public static class AlarmedCustCheck extends KeyedBroadcastProcessFunction < String, Tuple2 < String, String > , AlarmedCustomer,
    Tuple2 < String, String >> {
      private static final Logger LOG = LoggerFactory.getLogger(AlarmedCustCheck.class);

      public void processElement(Tuple2 < String, String > value, ReadOnlyContext ctx, Collector < Tuple2 < String, String >> out) throws Exception {
        // get customer_id of current transaction
        final String tId = value.f1.split(",")[3];
        LOG.info("[AlarmedCust] Checking transaction for customer: {}", tId);

        int alarmedCustCount = 0;
        for (Map.Entry < String, AlarmedCustomer> custEntry: ctx.getBroadcastState(alarmedCustStateDescriptor).immutableEntries()) {
          alarmedCustCount++;
          final String alarmedCustId = custEntry.getKey();
          final AlarmedCustomer cust = custEntry.getValue();

          if (tId.equals(alarmedCustId)) {
            LOG.warn("*** ALARM *** [AlarmedCust] Transaction from ALARMED customer: {} - FLAGGING", alarmedCustId);
            out.collect(new Tuple2 < String, String > ("__ALARM__", "Transaction: " + value + " is by an ALARMED customer"));
            return;
          }
        }
        LOG.info("[AlarmedCust] Customer {} checked against {} alarmed customers - OK", tId, alarmedCustCount);
      }

      public void processBroadcastElement(AlarmedCustomer cust, Context ctx, Collector < Tuple2 < String, String >> out) throws Exception {
        LOG.info("[AlarmedCust] Adding to broadcast state: {}", cust.getId());
        ctx.getBroadcastState(alarmedCustStateDescriptor).put(cust.getId(), cust);
        LOG.info("[AlarmedCust] Broadcast state updated. Customer {} is now flagged", cust.getId());
      }
    }

  public static class LostCardCheck extends KeyedBroadcastProcessFunction < String, Tuple2 < String, String > , LostCard, Tuple2 < String, String >> {
    private static final Logger LOG = LoggerFactory.getLogger(LostCardCheck.class);

    public void processElement(Tuple2 < String, String > value, ReadOnlyContext ctx, Collector < Tuple2 < String, String >> out) throws Exception {
      // get card_id of current transaction
      final String cId = value.f1.split(",")[5];
      LOG.info("[LostCard] Checking transaction with card: {}", cId);

      int lostCardCount = 0;
      for (Map.Entry < String, LostCard > cardEntry: ctx.getBroadcastState(lostCardStateDescriptor).immutableEntries()) {
        lostCardCount++;
        final String lostCardId = cardEntry.getKey();
        final LostCard card = cardEntry.getValue();

        if (cId.equals(lostCardId)) {
          LOG.warn("*** ALARM *** [LostCard] Transaction using LOST card: {} - FLAGGING", lostCardId);
          out.collect(new Tuple2 < String, String > ("__ALARM__", "Transaction: " + value + " issued via LOST card"));
          return;
        }
      }
      LOG.info("[LostCard] Card {} checked against {} lost cards - OK", cId, lostCardCount);
    }

    public void processBroadcastElement(LostCard card, Context ctx, Collector < Tuple2 < String, String >> out) throws Exception {
      LOG.info("[LostCard] Adding to broadcast state: {}", card.getId());
      ctx.getBroadcastState(lostCardStateDescriptor).put(card.getId(), card);
      LOG.info("[LostCard] Broadcast state updated. Card {} is now flagged as lost", card.getId());
    }
  }
}