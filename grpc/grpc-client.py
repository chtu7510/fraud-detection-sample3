import os
import time
import threading
import queue
import grpc
import transactions_pb2
import transactions_pb2_grpc
from utils.data_loader import (
    train_amounts, overall_fraud_ratio, account_list,
    merchant_list, device_list, location_list
)
from utils.generator import generate_transaction_with_timestamp
import numpy as np
from prometheus_client import Counter, start_http_server  # type: ignore

# Align pacing knobs with the TCP client: TPS controls send rate.
TPS = int(os.getenv("TPS", "100"))  # transactions per second
SEND_INTERVAL = 0 if TPS <= 0 else 1 / TPS
HEARTBEAT_SECS = float(os.getenv("HEARTBEAT_SECS", "5.0"))  # interval to log send rate
NUM_WORKERS = int(os.getenv("NUM_WORKERS", "5"))  # producer threads
METRICS_PORT = int(os.getenv("METRICS_PORT", "9107"))

channel = grpc.insecure_channel('localhost:50051')
stub = transactions_pb2_grpc.TransactionServiceStub(channel)

# Send counters for heartbeat (best-effort).
sent_count = 0
counter_lock = threading.Lock()
TX_QUEUE: "queue.Queue[dict]" = queue.Queue()
stop_event = threading.Event()

# Prometheus counter for sends
SENT_COUNTER = Counter("grpc_client_sent_total", "gRPC client: transactions sent")

def generate_transaction():
    tx = generate_transaction_with_timestamp(
        train_amounts, overall_fraud_ratio, account_list,
        merchant_list, device_list, location_list
    )
    tx.update({
        "currency": "USD",
        "merchant_category": np.random.choice(["grocery","electronics","travel"]),
        "account_age_days": np.random.randint(30,3650)
    })
    return tx

def transaction_stream():
    # Pace the stream to roughly TPS messages/sec (firehose if TPS<=0).
    global sent_count
    while True:
        tx = TX_QUEUE.get()
        if tx is None or stop_event.is_set():
            TX_QUEUE.task_done()
            break
        yield transactions_pb2.Transaction(
            TransactionID = tx["TransactionID"],
            TransactionAmt = tx["TransactionAmt"],
            isFraud = tx["isFraud"],
            card1 = tx["card1"],
            addr1 = tx["addr1"],
            addr2 = tx["addr2"],
            DeviceType = tx["DeviceType"],
            TransactionDT = tx["TransactionDT"],
            currency = tx["currency"],
            merchant_category = tx["merchant_category"],
            account_age_days = tx["account_age_days"]
        )
        with counter_lock:
            sent_count += 1
        SENT_COUNTER.inc()
        TX_QUEUE.task_done()

def heartbeat():
    # Periodically log how many transactions were sent in the last interval.
    global sent_count
    last_sent = 0
    while True:
        time.sleep(HEARTBEAT_SECS)
        with counter_lock:
            total = sent_count
        delta = total - last_sent
        rate = delta / HEARTBEAT_SECS
        print(
            f"[HEARTBEAT] interval={HEARTBEAT_SECS}s sent={delta} "
            f"rate={rate:.2f}/s total_sent={total}"
        )
        last_sent = total


def producer():
    """
    Generate transactions and enqueue them. Multiple producers share the same queue.
    """
    if SEND_INTERVAL and NUM_WORKERS > 0:
        # Divide target TPS across workers.
        interval = SEND_INTERVAL * NUM_WORKERS
    else:
        interval = 0

    while not stop_event.is_set():
        tx = generate_transaction()
        TX_QUEUE.put(tx)
        if interval:
            time.sleep(interval)


def main():
    hb = threading.Thread(target=heartbeat, daemon=True)
    hb.start()

    # Start producer pool to keep queue populated at target TPS.
    producers = [
        threading.Thread(target=producer, daemon=True) for _ in range(max(1, NUM_WORKERS))
    ]
    for t in producers:
        t.start()

    # Expose Prometheus metrics for send counters.
    try:
        start_http_server(METRICS_PORT)
        print(f"gRPC client metrics exporter running on port {METRICS_PORT}")
    except Exception as exc:
        print(f"[WARN] Failed to start metrics exporter on port {METRICS_PORT}: {exc}", file=sys.stderr)

    try:
        response = stub.StreamTransactions(transaction_stream())
        print("Server response:", response.message)
    except KeyboardInterrupt:
        print("Stopping gRPC client...")
    finally:
        stop_event.set()
        # Unblock transaction_stream if waiting.
        TX_QUEUE.put(None)
        for t in producers:
            t.join(timeout=1)

if __name__ == "__main__":
    main()
