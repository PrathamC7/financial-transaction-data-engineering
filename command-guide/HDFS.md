## **Step 1 — Start HDFS (Terminal 1)**
```bash
start-dfs.sh
```

## **Step 2 CREATE DIRECTORY**

```bash
hadoop fs -mkdir /data
hadoop fs -mkdir /data/bronze
hadoop fs -mkdir /data/bronze/transactions

hadoop fs -mkdir /data/checkpoint
hadoop fs -mkdir /data/checkpoint/transactions

```
## **Optional A DELETE DIR**
```bash
hadoop fs -rm -r /data/bronze/transactions
```
hdfs://localhost:9000/data/bronze/fraud_watchlist
## STEP 3 CREATE DIRECTORY
```bash
hadoop fs -mkdir /data/bronze/fraud_watchlist
hadoop fs -mkdir /data/checkpoint/fraud_watchlist

```
## **Optional B DELETE DIR**
```bash
hadoop fs -rm -r /data/bronze/fraud_watchlist
hadoop fs -rm -r /data/checkpoint/fraud_watchlist
```
## STEP 3 CREATE DIRECTORY
```bash
hadoop fs -mkdir /data/silver/fraud_watchlist
hadoop fs -mkdir /data/checkpoint/silver/fraud_watchlist

```
## **Optional B DELETE DIR**
```bash
hadoop fs -rm -r /data/silver/fraud_watchlist
hadoop fs -rm -r /data/checkpoint/silver/fraud_watchlist
```
```bash
hdfs dfs -rm -r -f \
/data/quarantine/fraud_watchlist \
/data/silver/fraud_watchlist \
/data/checkpoint/quarantine/fraud_watchlist \
/data/checkpoint/silver/fraud_watchlist \
/data/bronze/fraud_watchlist \
/data/checkpoint/fraud_watchlist \
/data/bronze/transactions \
/data/checkpoint/transactions
```
