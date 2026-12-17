2. Start streaming pipelines
Start them in this order:
1. Bronze layer
   - transactions_bronze.py
   - fraud_watchlist_bronze.py
   Ingest Kafka transactions and fraud watchlist files into HDFS.
2. Silver layer
   - transactions_silver.py
   - fraud_watchlist_silver.py
   Read Bronze data, clean and validate it, and write Silver data.
3. Customer Silver ingestion
   
   - customer_silver.py
   
   Run the initial/incremental MySQL customer ingestion. This is a batch job, not a continuous streaming pipeline.
4. Gold layer
   - transaction_count_by_minute.py
   - transaction_count_by_minute_sliding_window.py
   - high_value_transaction.py
   - fraud_card_alert.py
   Generate analytics and fraud alerts from Silver data.
5. Email alert layer
   - high_value_transaction_email_notifier.py
   - fraud_card_email_notifier.py


6. Start the producer last
Once all downstream pipelines are running, start your producer manually:
- producer_normal.py for normal transactions.
- producer_fraud_transaction.py for suspicious transactions.
- producer_fraud_card.py for card/watchlist simulation.