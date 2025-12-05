import pandas as pd
import numpy as np
from pathlib import Path

# Directory where data files are expected.
# If they don't exist, synthetic data will be generated.
DATA_DIR = Path(__file__).resolve().parent.parent / "data"

# Deterministic random generator (reproducible results)
RNG = np.random.default_rng(0)


def _load_or_generate_csv(filename, builder):
    """
    Attempt to load a CSV file from data/.
    If it doesn't exist, call builder() to generate a synthetic dataset.
    This makes the project run even without real Kaggle datasets.
    """
    path = DATA_DIR / filename
    if path.exists():
        return pd.read_csv(path)
    return builder()


def _synthetic_credit_card(rows: int = 500):
    """
    Generate a small credit-card-like dataset.
    Only the 'Class' column (fraud/non-fraud) is used later.
    3% fraud rate.
    """
    return pd.DataFrame({"Class": RNG.binomial(1, 0.03, size=rows)})


def _synthetic_transactions(rows: int = 1_000):
    """
    Generate a synthetic transaction dataset similar to the IEEE-CIS fraud dataset.

    Columns:
      - TransactionID : unique ID
      - TransactionAmt: random log-normal amounts (realistic distribution)
      - isFraud       : binary fraud label (3% fraud)
      - card1         : account ID (synthetic)
      - addr1         : region code (used as merchant surrogate)
      - addr2         : high-level region/country code
      - DeviceType    : device used for transaction
    """
    return pd.DataFrame(
        {
            "TransactionID": np.arange(1, rows + 1),
            "TransactionAmt": RNG.lognormal(mean=3.5, sigma=0.9, size=rows).round(2),
            "isFraud": RNG.binomial(1, 0.03, size=rows),
            "card1": RNG.integers(1000, 6000, size=rows),
            "addr1": RNG.integers(100, 999, size=rows),
            "addr2": RNG.choice([50, 60, 70, 80], size=rows),
            "DeviceType": RNG.choice(["mobile", "desktop", "tablet"], size=rows),
        }
    )


def _synthetic_identity(tx_df: pd.DataFrame):
    """
    Minimal synthetic identity dataset.
    The real dataset contains many fields, but here we only ensure we have DeviceType.
    """
    return pd.DataFrame(
        {
            "TransactionID": tx_df["TransactionID"],
            "DeviceType": tx_df["DeviceType"],  # passthrough of device info
        }
    )


# --- Load datasets (real or synthetic fallback) ---
cc = _load_or_generate_csv("creditcard.csv", _synthetic_credit_card)
train_transaction = _load_or_generate_csv("train_transaction.csv", _synthetic_transactions)
train_identity = _load_or_generate_csv(
    "train_identity.csv", lambda: _synthetic_identity(train_transaction)
)


# --- Ensure DeviceType exists in both datasets ---
# Some real sources omit it; without this, merging breaks.
if "DeviceType" not in train_transaction.columns:
    train_transaction["DeviceType"] = RNG.choice(
        ["mobile", "desktop", "tablet"], size=len(train_transaction)
    )

if "DeviceType" not in train_identity.columns:
    train_identity["DeviceType"] = RNG.choice(
        ["mobile", "desktop", "tablet"], size=len(train_identity)
    )


# --- Merge identity + transaction data ---
train_merged = train_transaction.merge(train_identity, on="TransactionID", how="left")

# If merge broke DeviceType (all null or missing), restore it from transaction table.
if "DeviceType" not in train_merged or train_merged["DeviceType"].isna().all():
    fallback = train_transaction.get("DeviceType", pd.Series([], dtype=str))
    train_merged["DeviceType"] = fallback.values[: len(train_merged)]


# --- Compute base variables used by generators ---
train_amounts = train_transaction["TransactionAmt"].values   # distribution for sampling
cc_fraud_ratio = cc["Class"].mean()                           # fraud % in credit-card data
train_fraud_ratio = train_transaction["isFraud"].mean()       # fraud % in transaction data

# Overall average fraud rate used for generating synthetic frauds
overall_fraud_ratio = (cc_fraud_ratio + train_fraud_ratio) / 2


# --- Build lists used for synthetic transaction generation ---
account_list = train_merged["card1"].dropna().unique().tolist()

# addr1 behaves like merchant categories (many unique values)
merchant_list = train_merged["addr1"].dropna().unique().tolist()

# device types used by generator
device_list = train_merged["DeviceType"].dropna().unique().tolist()

# Location represented as (addr1, addr2)
location_list = train_transaction[["addr1", "addr2"]].dropna().values.tolist()
