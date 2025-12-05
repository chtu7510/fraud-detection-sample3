"""
Train supervised fraud models (LogReg baseline, optional XGBoost).

Usage:
  PYTHONPATH=. python utils/train_model.py

Inputs:
  - Default: uses utils.data_loader.train_merged
  - Or set FEATURES_PATH to a CSV/Parquet of pre-built feature rows (exported by Spark)

Outputs:
  - models/vectorizer.pkl (DictVectorizer)
  - models/logreg.pkl
  - models/xgb.pkl (if xgboost installed)
"""
import os
from pathlib import Path
from typing import Dict, List

import joblib
import numpy as np
import pandas as pd
from sklearn.feature_extraction import DictVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import classification_report, roc_auc_score
from sklearn.model_selection import train_test_split

try:
    import xgboost as xgb  # type: ignore
except Exception:
    xgb = None

from utils.data_loader import train_merged  # type: ignore


def _amount_bucket(amount: float) -> str:
    if amount < 50:
        return "low"
    if amount < 200:
        return "medium"
    if amount < 1000:
        return "high"
    return "very_high"


def _geo_region(addr1: float) -> str:
    regions = ["NA", "EU", "APAC", "LATAM", "MEA"]
    try:
        return regions[int(addr1) % len(regions)]
    except Exception:
        return "unknown"


def build_records(df: pd.DataFrame) -> List[Dict]:
    records = []
    for _, row in df.iterrows():
        amt = float(row.get("TransactionAmt", 0))
        addr1 = row.get("addr1")
        records.append(
            {
                "TransactionAmt": amt,
                "amount_bucket": _amount_bucket(amt),
                "DeviceType": row.get("DeviceType"),
                "geo_region": _geo_region(addr1),
                # Velocity placeholders (training data lacks history; keep keys consistent with inference)
                "acct_count_1h": 0,
                "acct_sum_1h": 0.0,
                "acct_last_amt": 0.0,
                "merch_count_1h": 0,
                "merch_sum_1h": 0.0,
                "merch_last_amt": 0.0,
                # Risk band placeholders (will be enriched at runtime)
                "customer_risk_band": "unknown",
                "merchant_risk_band": "unknown",
            }
        )
    return records


def train_logreg(X, y):
    clf = LogisticRegression(max_iter=1000, class_weight="balanced")
    clf.fit(X, y)
    return clf


def train_xgb(X, y):
    if xgb is None:
        return None
    dtrain = xgb.DMatrix(X, label=y)
    params = {"objective": "binary:logistic", "eval_metric": "auc", "max_depth": 4, "eta": 0.2}
    model = xgb.train(params, dtrain, num_boost_round=60)
    return model


def main():
    model_dir = Path("models")
    model_dir.mkdir(exist_ok=True)

    features_path = os.getenv("FEATURES_PATH")
    if features_path:
        if features_path.endswith(".parquet"):
            df = pd.read_parquet(features_path)
        else:
            df = pd.read_csv(features_path)
    else:
        df = train_merged.copy()
    df = df.dropna(subset=["TransactionAmt", "isFraud"])

    records = build_records(df)
    labels = df["isFraud"].astype(int).values

    vec = DictVectorizer(sparse=True)
    X = vec.fit_transform(records)
    X_train, X_val, y_train, y_val = train_test_split(X, labels, test_size=0.2, random_state=42, stratify=labels)

    logreg = train_logreg(X_train, y_train)
    y_pred_prob = logreg.predict_proba(X_val)[:, 1]
    print("LogReg ROC-AUC:", roc_auc_score(y_val, y_pred_prob))
    print(classification_report(y_val, (y_pred_prob > 0.5).astype(int)))

    joblib.dump(vec, model_dir / "vectorizer.pkl")
    joblib.dump(logreg, model_dir / "logreg.pkl")

    if xgb:
        xgb_model = train_xgb(X_train, y_train)
        if xgb_model:
            xgb_model.save_model(str(model_dir / "xgb.pkl"))


if __name__ == "__main__":
    main()
