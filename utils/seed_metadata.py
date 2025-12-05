"""
Seed Postgres customer/merchant metadata tables from the generator's datasets (card1 -> customers, addr1 -> merchants).

Usage:
  PYTHONPATH=. POSTGRES_DSN=postgres://user:pass@host:5432/db python utils/seed_metadata.py

Optional env:
  CUSTOMER_TABLE (default: customer_metadata)
  MERCHANT_TABLE (default: merchant_metadata)
  SAMPLE_SIZE_ACCOUNTS (int, default: 500)
  SAMPLE_SIZE_MERCHANTS (int, default: 300)
"""
import os
import random
import sys
from typing import List

import psycopg2

# Import synthetic lists from data_loader (uses real datasets if present)
# card1 -> account_list (customer), addr1 -> merchant_list
from utils.data_loader import account_list, merchant_list  # type: ignore


def sample_values(values: List, n: int) -> List:
    if n >= len(values):
        return list(values)
    return random.sample(values, n)


def ensure_tables(conn, customer_table: str, merchant_table: str):
    with conn.cursor() as cur:
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {customer_table} (
                account_id BIGINT PRIMARY KEY,
                risk_band TEXT,
                segment TEXT,
                country TEXT
            );
            """
        )
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {merchant_table} (
                merchant_id BIGINT PRIMARY KEY,
                risk_band TEXT,
                category TEXT,
                country TEXT
            );
            """
        )
    conn.commit()


def seed_customers(conn, table: str, accounts: List[int]):
    risk_bands = ["low", "medium", "high"]
    segments = ["consumer", "small_business", "enterprise"]
    countries = ["US", "CA", "UK", "DE", "IN", "SG", "BR", "AU"]
    rows = []
    for acct in accounts:
        rows.append(
            (
                int(acct),
                random.choice(risk_bands),
                random.choice(segments),
                random.choice(countries),
            )
        )
    with conn.cursor() as cur:
        cur.executemany(
            f"""
            INSERT INTO {table} (account_id, risk_band, segment, country)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (account_id) DO NOTHING;
            """,
            rows,
        )
    conn.commit()
    return len(rows)


def seed_merchants(conn, table: str, merchants: List[int]):
    risk_bands = ["low", "medium", "high"]
    categories = ["grocery", "electronics", "travel", "fashion", "fuel", "digital"]
    countries = ["US", "CA", "UK", "DE", "IN", "SG", "BR", "AU"]
    rows = []
    for merch in merchants:
        rows.append(
            (
                int(merch),
                random.choice(risk_bands),
                random.choice(categories),
                random.choice(countries),
            )
        )
    with conn.cursor() as cur:
        cur.executemany(
            f"""
            INSERT INTO {table} (merchant_id, risk_band, category, country)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (merchant_id) DO NOTHING;
            """,
            rows,
        )
    conn.commit()
    return len(rows)


def main():
    dsn = os.getenv("POSTGRES_DSN")
    customer_table = os.getenv("CUSTOMER_TABLE", "customer_metadata")
    merchant_table = os.getenv("MERCHANT_TABLE", "merchant_metadata")
    sample_accounts = int(os.getenv("SAMPLE_SIZE_ACCOUNTS", "500"))
    sample_merchants = int(os.getenv("SAMPLE_SIZE_MERCHANTS", "300"))

    if not dsn:
        print("POSTGRES_DSN is required", file=sys.stderr)
        sys.exit(1)

    # Sample to avoid flooding DB
    accounts = sample_values(account_list, sample_accounts)
    merchants = sample_values(merchant_list, sample_merchants)

    conn = psycopg2.connect(dsn)
    try:
        ensure_tables(conn, customer_table, merchant_table)
        c_count = seed_customers(conn, customer_table, accounts)
        m_count = seed_merchants(conn, merchant_table, merchants)
        print(f"Seeded {c_count} customers into {customer_table} and {m_count} merchants into {merchant_table}")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
