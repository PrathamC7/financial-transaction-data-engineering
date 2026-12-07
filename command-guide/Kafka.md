## **Step 1 — Start Zookeeper (Terminal 1)**
```bash
cd $KAFKA_HOME

zookeeper-server-start.sh ./config/zookeeper.properties
```

## **Step 2 — Start Kafka Broker (Terminal 2)**

```bash
cd $KAFKA_HOME

kafka-server-start.sh ./config/server.properties
```

## **Step 3 — Create Kafka Topic (Terminal 2)**

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic transactions \
  --partitions 3 \
  --replication-factor 1
```

  ## **Step 4 — Verify topic**
```bash
  kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic transactions
```

THEN CONFIGURE THE PRODUCER in \kafka_producer

## **Step 5 - Install all the dependencies** 
```md
pip install -r kafka_producer/requirements.txt 
```

## **Optional(A) Consume the message as console_consumer**
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic transactions \
  --from-beginning \
  --property print.key=true




