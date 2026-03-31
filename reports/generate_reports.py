import psycopg2
import csv
import os
from datetime import date, datetime

# Connection — using port 5434 (our Postgres)
PG_CONN = {
    "host":     "127.0.0.1",
    "port":     5434,
    "dbname":   "payments_dw",
    "user":     "payments_user",
    "password": "payments_pass",
    "options":  "-c TimeZone=UTC"
}

os.makedirs("reports", exist_ok=True)


def export_settlement_report():
    """Generate daily settlement CSV report."""
    print("Generating settlement report...")
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()

    cur.execute("""
        SELECT
            settlement_date,
            merchant_id,
            currency,
            total_amount,
            transaction_count,
            approved_count,
            declined_count,
            decline_rate_pct,
            estimated_fees,
            report_generated_at
        FROM mart_daily_settlement
        ORDER BY settlement_date DESC, total_amount DESC
    """)

    rows    = cur.fetchall()
    headers = [
        "settlement_date", "merchant_id", "currency",
        "total_amount", "transaction_count", "approved_count",
        "declined_count", "decline_rate_pct",
        "estimated_fees", "report_generated_at"
    ]

    filename = f"reports/settlement_report_{date.today()}.csv"
    with open(filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)

    cur.close()
    conn.close()
    print(f"Settlement report: {filename}")
    print(f"Total rows: {len(rows)}")

    # Print top 5 preview
    print("\nTop 5 merchants by revenue:")
    print(f"{'Merchant':<12} {'Currency':<8} {'Revenue':>12} {'Txns':>6} {'Fees':>10}")
    print("-" * 52)
    for row in rows[:5]:
        print(f"{row[1]:<12} {row[2]:<8} {float(row[3]):>12,.2f} {row[4]:>6} {float(row[8]):>10,.2f}")


def export_fraud_report():
    """Generate fraud alerts CSV report."""
    print("\nGenerating fraud alerts report...")
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()

    cur.execute("""
        SELECT
            fraud_category,
            rejection_reason,
            merchant_id,
            currency,
            flagged_count,
            total_flagged_amount,
            avg_flagged_amount,
            min_flagged_amount,
            max_flagged_amount,
            first_flagged_at,
            last_flagged_at,
            report_generated_at
        FROM mart_fraud_summary
        ORDER BY flagged_count DESC
    """)

    rows    = cur.fetchall()
    headers = [
        "fraud_category", "rejection_reason", "merchant_id",
        "currency", "flagged_count", "total_flagged_amount",
        "avg_flagged_amount", "min_flagged_amount", "max_flagged_amount",
        "first_flagged_at", "last_flagged_at", "report_generated_at"
    ]

    filename = f"reports/fraud_alerts_{date.today()}.csv"
    with open(filename, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)

    cur.close()
    conn.close()
    print(f"Fraud report: {filename}")
    print(f"Total rows: {len(rows)}")

    # Print summary
    print("\nFraud by category:")
    print(f"{'Category':<20} {'Reason':<25} {'Count':>6} {'Total Amount':>14}")
    print("-" * 68)
    for row in rows[:10]:
        print(f"{row[0]:<20} {row[1]:<25} {row[4]:>6} {float(row[5]):>14,.2f}")


def print_summary():
    """Print overall pipeline summary."""
    conn = psycopg2.connect(**PG_CONN)
    cur  = conn.cursor()

    print("\n" + "="*60)
    print("  PAYMENTS PLATFORM — DAILY SUMMARY")
    print("="*60)

    # Total transactions
    cur.execute("SELECT COUNT(*), SUM(amount), AVG(amount) FROM fact_transactions")
    row = cur.fetchone()
    print(f"\n  Total transactions: {row[0]:,}")
    print(f"  Total volume:       ${float(row[1]):,.2f}")
    print(f"  Average amount:     ${float(row[2]):,.2f}")

    # Approval rate
    cur.execute("""
        SELECT
            auth_result,
            COUNT(*) as cnt,
            ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 1) as pct
        FROM fact_transactions
        GROUP BY auth_result
    """)
    rows = cur.fetchall()
    print(f"\n  Authorization results:")
    for row in rows:
        print(f"    {row[0]:<12} {row[1]:>6,} ({row[2]}%)")

    # Fraud signals
    cur.execute("SELECT COUNT(*), rejection_reason FROM fact_fraud_signals GROUP BY rejection_reason")
    rows = cur.fetchall()
    print(f"\n  Fraud signals:")
    for row in rows:
        print(f"    {row[1]:<30} {row[0]:>4,} flagged")

    # Top currency
    cur.execute("""
        SELECT currency, COUNT(*) as cnt
        FROM fact_transactions
        GROUP BY currency
        ORDER BY cnt DESC LIMIT 3
    """)
    rows = cur.fetchall()
    print(f"\n  Top currencies: {', '.join([f'{r[0]} ({r[1]:,})' for r in rows])}")

    cur.close()
    conn.close()
    print("\n" + "="*60)


if __name__ == "__main__":
    print("="*60)
    print("  Payments Platform — Report Generator")
    print(f"  Date: {date.today()}")
    print("="*60)

    export_settlement_report()
    export_fraud_report()
    print_summary()

    print("\nReports saved to reports/ folder")