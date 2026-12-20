# flink-lab

A playground for learning Apache Flink 1.13 with small, self-contained Java examples:

| Example | Package | API | What it shows |
|---|---|---|---|
| Bank fraud detection | `com.alex.fraud` | DataStream | Socket source, broadcast state, keyed tumbling windows, stream union, file sink |
| Stock analysis | `com.alex.stock` | DataStream | File source, event time and watermarks, windowed stats with keyed state, threshold alerts |
| Joins | `com.alex.joins` | DataSet (batch) | Inner, left outer, right outer and full outer joins |
| Side outputs | `com.alex.streaming.SideOutput` | DataStream | `ProcessFunction` with `OutputTag`s splitting one stream into three |

## Requirements

- JDK 17 or 21. The code compiles for Java 17. Flink 1.13 is old, so newer JDKs such as 27 aren't supported.
- Maven 3, or IntelliJ with the Maven project imported.
- Flink 1.13.1. Its dependencies come from `pom.xml`, so you don't need a separate Flink installation to run locally.

Every example runs in an embedded local Flink cluster from its `main` method. Run each one from the **project root**, because the input paths are relative to it.

## Project layout

```
src/main/java/com/alex/
├── fraud/                  # bank fraud detection
│   ├── Bank.java                 # original single-file version
│   ├── BankFraudDetection.java   # refactored version (uses config/, functions/, model/)
│   ├── BankDataServer.java       # socket server that replays bank_data.txt
│   ├── config/  functions/  model/
├── stock/Stock.java        # stock price/volume analysis
└── joins/                  # batch join examples
src/main/resources/
├── bank_data.txt  alarmed_cust.txt  lost_cards.txt   # fraud data
├── FUTURES_TRADES.txt                                # stock data
└── joins/person.txt  joins/location.txt              # join data
```

---

## 1. Bank fraud detection

Watches a stream of bank transactions and flags suspicious ones using four rules:

1. **Alarmed customers**: the transaction belongs to a customer on the alarmed list.
2. **Lost cards**: the transaction uses a card reported lost or stolen.
3. **Excessive transactions**: more than 10 transactions from one customer in a 10-second window.
4. **Frequent city changes**: 2 or more city changes for one customer in a 10-second window.

There are two versions of the job:
- **`Bank`** is the original version, with everything in one file.
- **`BankFraudDetection`** is the refactored version. Settings are in `config/FraudDetectionConfig`, each rule has its own class in `functions/` (`AlarmedCustomerCheckFunction`, `LostCardCheckFunction`, `ExcessiveTransactionsFilter`, `CityChangeProcessFunction`), and the POJOs are in `model/`. Unit tests are in `src/test`.

**How it works**
- `alarmed_cust.txt` and `lost_cards.txt` are sent to every parallel task as **broadcast state**, so each transaction is checked against local copies.
- The excessive-transaction and city-change rules use **10-second tumbling windows** keyed by customer.
- The four alert streams are **unioned** into one stream, which is printed and written with a `StreamingFileSink`.

**Data**
- `bank_data.txt` has 53 transactions in the format `txn_id,timestamp,city,customer_id,card_id,account_number,amount`.
- `alarmed_cust.txt` has 17 entries in the format `customer_id,card_id`.
- `lost_cards.txt` has 35 entries in the format `account_number,timestamp,name,status`.

**Run**
1. Start `com.alex.fraud.BankDataServer`. It listens on `localhost:9090` and prints `Bank Data Server started on port 9090`.
2. Start `com.alex.fraud.BankFraudDetection` (or `com.alex.fraud.Bank`).

Alerts are printed to the console with the prefix `__ALARM__`. They are also written to the folder set by `FraudDetectionConfig.OUTPUT_PATH`, and `Bank.java` has its own path in the code. That path is absolute, so change it for your machine.

**Expected alerts with the sample data**
- Alarmed customers: `id_576tck`, `id_158gsb`, `id_909ktr`
- Lost card: `130288773617`
- Excessive transactions: `id_741yce`, `id_135pfx`
- Frequent city changes: `id_741yce` (Amsterdam → Paris → Amsterdam)

Settings such as the port, window sizes and thresholds are in `FraudDetectionConfig`.

---

## 2. Stock analysis

`com.alex.stock.Stock` reads `FUTURES_TRADES.txt` (`date,time,price,volume`) with a `FileSource`. It assigns event-time timestamps and computes two outputs:

- **Per-minute report**: max and min price and volume in each 1-minute tumbling window, compared with the previous window using keyed `ValueState`. Written to `./report.txt/`.
- **Large-delta alert**: an alert when the price moves more than 5% across 5-minute windows. Written to `./Alert.txt/`.

Checkpointing is on (every 5 seconds). Run the `main` method from the project root.

---

## 3. Joins (batch)

These jobs join `joins/person.txt` (`id,name`) with `joins/location.txt` (`id,city`) on `id`:

| Class | Result |
|---|---|
| `InnerJoin` | Only ids present in both files |
| `LeftOuterJoin` | Every person, with `NULL` when there is no location |
| `RightOuterJoin` | Every location, with `NULL` when there is no person |
| `FullOuterJoin` | Every id from both files |

By default the result is printed to stdout, sorted by id. The optional arguments are:

```
--input1 <persons file>  --input2 <locations file>  --output <csv path>
```

`--output` writes a single space-separated file and overwrites it if it exists.

---

## 4. Side outputs

`com.alex.streaming.SideOutput` tokenizes the built-in Hamlet excerpt (`common/Hamlet`) with the shared `Tokenizer`, then `WordLengthSplitter` routes each word by length in a single operator:

| Stream | Words | Output |
|---|---|---|
| main | shorter than the limit | running count per word, e.g. `short:8> (to,15)` |
| `EXACT` side output | exactly the limit | the word, e.g. `exact:2> sleep` |
| `LONGER` side output | longer than the limit | the word, e.g. `long:4> whether` |

The side outputs carry `String` while the main output carries `(word, count)` tuples: a side output can have its own type. Read them with `getSideOutput(tag)` on the `SingleOutputStreamOperator` that `process()` returns.

Optional arguments: `--length <n>` (default 5), and `--port <port>` / `--host <host>` to read lines from a socket (`nc -lk 9999`) instead of the built-in text.

---

## 5. Kafka to MySQL (connector)

`com.alex.connectors.mysql.KafkaToMySQL` reads JSON students from the Redpanda topic `student` and writes them to the MySQL table `test.Student`. Both run in `docker-compose.yml`.

```
KafkaSource ──> parse JSON ──> windowAll (tumbling, 10 s) ──> SinkToMySQL
 (student)      (drop bad)      one List<Student> per window   one JDBC batch + commit per list
```

- `SinkToMySQL` is a hand-written `RichSinkFunction`: `open()` connects and prepares the statement, `invoke()` writes a whole window as one batch in one transaction, `close()` releases everything.
- It **upserts** on `id` (`ON DUPLICATE KEY UPDATE`). Flink delivers at-least-once here, so after a restart some records arrive again. A plain `INSERT` would fail on the duplicate key; the upsert just rewrites the same row.
- Malformed JSON is logged and dropped instead of failing the job.
- `windowAll` isn't keyed, so it always runs as a single task, and so does the sink.

**Run**
1. `docker compose up -d` (MySQL is on host port **3307**, because a native MySQL may already use 3306).
2. Start `KafkaToMySQL`. Optional: `--window-seconds 5`, `--brokers`, `--topic`, `--jdbc-url`, `--jdbc-user`, `--jdbc-password`.
3. Start `com.alex.connectors.mysql.StudentProducer` to send test data (`--count 100 --interval-ms 500`).
4. Check: `docker exec mysql mysql -uroot -proot123456 -e "SELECT COUNT(*) FROM test.Student"`

Outside IntelliJ, Flink 1.13 on JDK 17+ needs `--add-opens=java.base/java.lang=ALL-UNNAMED` (plus `java.util`, `java.lang.reflect`, `java.io`, `java.nio`, `sun.nio.ch`, `java.net`, `java.text`, `java.time`, `java.util.concurrent`) on the `java` command line.

---

## Building

```bash
mvn package      # builds target/flink-lab-1.0-SNAPSHOT-jar-with-dependencies.jar
mvn test         # runs the fraud detection unit tests
```
