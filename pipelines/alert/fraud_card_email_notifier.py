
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
    "fraud_card_alert"
)

CHECKPOINT_PATH = (
    "hdfs://localhost:9000/data/checkpoint/alert/"
    "fraud_card_alert_email_notifier"
)


if not EMAIL_FROM or not APP_PASSWORD:
    raise ValueError(
        "EMAIL_FROM and EMAIL_APP_PASSWORD must be configured in .env"
    )


spark = (
    SparkSession.builder
    .appName("fraud_card_alert_email_notifier")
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
# Create HTML Email Body
# --------------------------------------------------

def create_fraud_alert_email_body(alert_data):
    """Create HTML email body for a fraud card alert."""

    return f"""
    <html>
    <body style="font-family: Arial, sans-serif;">

        <h2 style="color: #dc3545;">
            🚨 FRAUD ALERT - Suspicious Activity Detected
        </h2>

        <p>Dear {html.escape(str(alert_data['customer_name']))},</p>

        <p>
            <strong style="color: #dc3545;">URGENT:</strong>
            We detected suspicious activity on your card
            that matches our fraud watchlist.
        </p>

        <div style="
            background-color: #fff3cd;
            padding: 15px;
            border-left: 4px solid #dc3545;
            margin: 20px 0;
        ">

            <h3 style="color: #dc3545;">Fraud Details</h3>

            <ul style="list-style-type: none; padding-left: 0;">

                <li><strong>Alert Type:</strong>
                    {html.escape(str(alert_data['alert_type']))}</li>

                <li><strong>Risk Level:</strong>
                    {html.escape(str(alert_data['risk_level']))}</li>

                <li><strong>Watchlist Type:</strong>
                    {html.escape(str(alert_data['watch_type']))}</li>

                <li><strong>Reason:</strong>
                    {html.escape(str(alert_data['reason_description']))}</li>

                <li><strong>Action Required:</strong>
                    {html.escape(str(alert_data['action']))}</li>

            </ul>
        </div>

        <div style="
            background-color: #f8f9fa;
            padding: 15px;
            border-left: 4px solid #6c757d;
            margin: 20px 0;
        ">

            <h3>Transaction Details</h3>

            <ul style="list-style-type: none; padding-left: 0;">

                <li><strong>Transaction ID:</strong>
                    {html.escape(str(alert_data['transaction_id']))}</li>

                <li><strong>Card Number:</strong>
                    ****{html.escape(str(alert_data['card_number_masked']))}</li>

                <li><strong>Amount:</strong>
                    {html.escape(str(alert_data['currency']))}
                    {alert_data['amount']:,.2f}</li>

                <li><strong>Merchant:</strong>
                    {html.escape(str(alert_data['merchant_name']))}
                    ({html.escape(str(alert_data['merchant_category']))})</li>

                <li><strong>Transaction Type:</strong>
                    {html.escape(str(alert_data['transaction_type']))}</li>

                <li><strong>Payment Channel:</strong>
                    {html.escape(str(alert_data['payment_channel']))}</li>

                <li><strong>Location:</strong>
                    {html.escape(str(alert_data['transaction_city']))},
                    {html.escape(str(alert_data['transaction_country']))}</li>

                <li><strong>International:</strong>
                    {'Yes' if alert_data['is_international'] else 'No'}</li>

                <li><strong>Date/Time:</strong>
                    {html.escape(str(alert_data['transaction_timestamp']))}</li>

                <li><strong>Status:</strong>
                    {html.escape(str(alert_data['transaction_status']))}</li>

            </ul>
        </div>

        <div style="
            background-color: #f8d7da;
            padding: 15px;
            border-left: 4px solid #dc3545;
            margin: 20px 0;
        ">

            <h3 style="color: #721c24;">
                IMMEDIATE ACTION REQUIRED
            </h3>

            <ol style="color: #721c24;">

                <li>
                    <strong>If you DID NOT authorize this transaction:</strong>
                    <ul>
                        <li>Contact your bank immediately through its
                            official fraud reporting channel.</li>
                        <li>Follow your bank's instructions regarding
                            blocking or securing your card.</li>
                    </ul>
                </li>

                <li>
                    <strong>If you DID authorize this transaction:</strong>
                    <ul>
                        <li>Contact your bank through its official
                            channels to verify the alert.</li>
                    </ul>
                </li>

            </ol>
        </div>

        <div style="
            background-color: #e7f3ff;
            padding: 15px;
            border-left: 4px solid #0d6efd;
            margin: 20px 0;
        ">

            <h3 style="color: #084298;">Watchlist Information</h3>

            <ul style="list-style-type: none; padding-left: 0;">

                <li><strong>Watchlist ID:</strong>
                    {html.escape(str(alert_data['watchlist_id']))}</li>

                <li><strong>Reported By:</strong>
                    {html.escape(str(alert_data['reported_by']))}</li>

                <li><strong>Reported Source:</strong>
                    {html.escape(str(alert_data['reported_source']))}</li>

                <li><strong>Watchlist Location:</strong>
                    {html.escape(str(alert_data['watchlist_city']))},
                    {html.escape(str(alert_data['watchlist_country']))}</li>

                <li><strong>Effective From:</strong>
                    {html.escape(str(alert_data['watchlist_effective_from']))}</li>

            </ul>
        </div>

        <p style="color: #dc3545; font-weight: bold;">
            Your account security is our top priority.
        </p>

        <hr style="border-top: 1px solid #ddd;">

        <p style="font-size: 12px; color: #6c757d;">

            Alert ID: {html.escape(str(alert_data['alert_id']))}<br>

            Alert Timestamp:
            {html.escape(str(alert_data['alert_timestamp']))}<br>

            This is an automated fraud alert from FinGuard
            Transaction Monitoring System.<br>

            <strong>Never share your card details or OTP with anyone.</strong>

        </p>

    </body>
    </html>
    """


# --------------------------------------------------
# Process Each Micro-Batch
# --------------------------------------------------

def send_fraud_alert_emails(df, batch_id):
    """Send fraud alert emails for each micro-batch."""

    rows = df.collect()

    print(
        f"Batch {batch_id}: Processing {len(rows)} fraud alert(s)"
    )

    success_count = 0
    failure_count = 0

    for row in rows:

        try:

            if not row.customer_email:
                raise ValueError("Customer email is missing")

            # Mask card number - only last 4 digits are exposed
            card_number_masked = (
                str(row.card_number)[-4:]
                if row.card_number
                else "****"
            )

            alert_data = {
                "alert_id": row.alert_id,
                "alert_type": row.alert_type,
                "alert_timestamp": row.alert_timestamp,
                "customer_name": row.customer_name,
                "transaction_id": row.transaction_id,
                "card_number_masked": card_number_masked,
                "amount": float(row.amount),
                "currency": row.currency,
                "merchant_name": row.merchant_name,
                "merchant_category": row.merchant_category,
                "transaction_type": row.transaction_type,
                "payment_channel": row.payment_channel,
                "transaction_city": row.transaction_city,
                "transaction_country": row.transaction_country,
                "transaction_timestamp": row.transaction_timestamp,
                "is_international": row.is_international,
                "transaction_status": row.transaction_status,
                "watchlist_id": row.watchlist_id,
                "watch_type": row.watch_type,
                "risk_level": row.risk_level,
                "action": row.action,
                "reason_description": row.reason_description,
                "reported_by": row.reported_by,
                "reported_source": row.reported_source,
                "watchlist_city": row.watchlist_city or "N/A",
                "watchlist_country": row.watchlist_country or "N/A",
                "watchlist_effective_from": row.watchlist_effective_from
            }

            subject = (
                f"FRAUD ALERT - {alert_data['risk_level']} Risk - "
                f"{alert_data['alert_id']}"
            )

            body = create_fraud_alert_email_body(alert_data)

            send_email(
                row.customer_email,
                subject,
                body
            )

            success_count += 1

            print(
                f"Fraud alert email sent for transaction "
                f"{row.transaction_id}"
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
# Read Gold Fraud Alerts as Stream
# --------------------------------------------------

fraud_alerts = (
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
    fraud_alerts.writeStream
    .foreachBatch(send_fraud_alert_emails)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()
