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