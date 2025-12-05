"""
Simple REST scoring endpoint exposing the same hybrid scoring used by the risk adapter.

Usage:
  PYTHONPATH=. API_KEY=changeme uvicorn services.model_server:app --host 0.0.0.0 --port 8090

Env:
  API_KEY (optional): if set, requests must include x-api-key header
  MODEL_DIR, RISK_API_URL, RISK_API_KEY, MODEL_RELOAD_INTERVAL_SEC: same as risk_adapter.py
"""
import os
from typing import Any, Dict, Optional

from fastapi import FastAPI, Header, HTTPException, status

from services import risk_adapter

API_KEY = os.getenv("API_KEY")

app = FastAPI(title="Fraud Scoring Service", version="0.1.0")


def check_api_key(header_key: Optional[str]):
    if API_KEY and header_key != API_KEY:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Invalid API key")


@app.post("/score")
def score(payload: Dict[str, Any], x_api_key: Optional[str] = Header(None)):
    check_api_key(x_api_key)
    scored = risk_adapter._score(payload)  # uses auto-reload and hybrid scoring
    return scored


@app.get("/healthz")
def health():
    return {"status": "ok", "models_loaded": bool(risk_adapter.vectorizer or risk_adapter.logreg_model or risk_adapter.xgb_model)}
