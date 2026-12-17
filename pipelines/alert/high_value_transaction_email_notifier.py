
import os
import smtplib
import html

from dotenv import load_dotenv
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

from pyspark.sql import SparkSession


load_dotenv()


# --------------------------------------------------
# Configuration
# --------------------------------------------------

EMAIL_FROM = os.getenv("EMAIL_FROM", "prathamc790@gmail.com")
APP_PASSWORD = os.getenv("EMAIL_APP_PASSWORD", "xvwa lcbn fzzi alsu")

GOLD_PATH = (
    "hdfs://localhost:9000/data/gold/"
    "high_value_transactions_alert"
)

CHECKPOINT_PATH = (
    "hdfs://localhost:9000/data/checkpoint/alert/"
    "high_value_transaction_email_notifier"
)


if not EMAIL_FROM or not APP_PASSWORD:
    raise ValueError(
        "EMAIL_FROM and EMAIL_APP_PASSWORD must be configured in .env"
    )


spark = (
    SparkSession.builder
    .appName("high_value_transaction_email_notifier")
    .getOrCreate()
)


# --------------------------------------------------
# Send Email
# --------------------------------------------------

def send_email(to_email, subject, body):
    """Send an HTML email using Gmail SMTP."""

    msg = MIMEMultipart()
    msg["From"] = EMAIL_FROM
    msg["To"] = to_email
    msg["Subject"] = subject

    msg.attach(MIMEText(body, "html"))

    with smtplib.SMTP("smtp.gmail.com", 587) as server:
        server.starttls()
        server.login(EMAIL_FROM, APP_PASSWORD)
        server.send_message(msg)


# --------------------------------------------------
# Create HTML Email
# --------------------------------------------------

def create_alert_email_body(alert_data):
    """Create HTML email body for a high-value transaction."""

    return f"""
    <html>
    <body style="font-family: Arial, sans-serif;">

        <h2 style="color: #d9534f;">
            ⚠️ High Value Transaction Alert
        </h2>

        <p>Dear {html.escape(str(alert_data['customer_name']))},</p>

        <p>
            We detected a transaction that exceeded your configured limit:
        </p>

        <div style="
            background-color: #f8f9fa;
            padding: 15px;
            border-left: 4px solid #d9534f;
            margin: 20px 0;
        ">

            <h3>Transaction Details</h3>

            <ul style="list-style-type: none; padding-left: 0;">

                <li>
                    <strong>Transaction ID:</strong>
                    {html.escape(str(alert_data['transaction_id']))}
                </li>

                <li>
                    <strong>Amount:</strong>
                    {html.escape(str(alert_data['currency']))}
                    {alert_data['transaction_amount']:,.2f}
                </li>

                <li>
                    <strong>Your Limit:</strong>
                    {html.escape(str(alert_data['currency']))}
                    {alert_data['transaction_limit']:,.2f}
                </li>

                <li>
                    <strong>Merchant:</strong>
                    {html.escape(str(alert_data['merchant_name']))}
                    ({html.escape(str(alert_data['merchant_category']))})
                </li>

                <li>
                    <strong>Location:</strong>
                    {html.escape(str(alert_data['city']))},
                    {html.escape(str(alert_data['country']))}
                </li>

                <li>
                    <strong>Date/Time:</strong>
                    {html.escape(str(alert_data['transaction_timestamp']))}
                </li>

            </ul>
        </div>

        <p><strong>Action Required:</strong></p>

        <ul>
            <li>If you authorized this transaction, no action is needed.</li>
            <li>
                If you did NOT authorize this transaction,
                contact your bank immediately through its official channels.
            </li>
        </ul>

        <p>For your security, we're monitoring your account closely.</p>

        <hr style="border-top: 1px solid #ddd;">

        <p style="font-size: 12px; color: #6c757d;">
            Alert ID: {html.escape(str(alert_data['alert_id']))}<br>
            This is an automated message from FinGuard Transaction
            Monitoring System.
        </p>

    </body>
    </html>
    """


# --------------------------------------------------
# Process Each Micro-Batch
# --------------------------------------------------

def send_high_value_alert_emails(df, batch_id):
    """Send emails for high-value transaction alerts."""

    rows = df.collect()

    print(
        f"Batch {batch_id}: Processing {len(rows)} alert(s)"
    )

    success_count = 0
    failure_count = 0

    for row in rows:

        try:
            if not row.customer_email:
                raise ValueError("Customer email is missing")

            alert_data = {
                "alert_id": row.alert_id,
                "customer_name": row.customer_name,
                "transaction_id": row.transaction_id,
                "transaction_amount": float(row.transaction_amount),
                "currency": row.currency,
                "transaction_limit": float(row.transaction_limit),
                "merchant_name": row.merchant_name,
                "merchant_category": row.merchant_category,
                "transaction_timestamp": row.transaction_timestamp,
                "city": row.city,
                "country": row.country
            }

            subject = (
                f"High Value Transaction Alert - "
                f"{alert_data['alert_id']}"
            )

            body = create_alert_email_body(alert_data)

            send_email(
                row.customer_email,
                subject,
                body
            )

            success_count += 1

            print(
                f"Email sent for transaction {row.transaction_id}"
            )

        except Exception as e:

            failure_count += 1

            print(
                f"Failed alert {row.alert_id}: {e}"
            )

    print(
        f"Batch {batch_id} complete: "
        f"{success_count} succeeded, "
        f"{failure_count} failed"
    )


# --------------------------------------------------
# Read Gold Alerts as Stream
# --------------------------------------------------

high_value_alerts = (
    spark.readStream
    .format("parquet")
    .schema(
        spark.read
        .parquet(GOLD_PATH)
        .schema
    )
    .load(GOLD_PATH)
)


# --------------------------------------------------
# Start Email Notification Stream
# --------------------------------------------------

query = (
    high_value_alerts.writeStream
    .foreachBatch(send_high_value_alert_emails)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()
