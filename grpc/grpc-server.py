import os
import sys
import grpc
import requests
from concurrent import futures
import transactions_pb2
import transactions_pb2_grpc
import threading
import time
from prometheus_client import Counter, Histogram, start_http_server  # type: ignore

# Mirror TCP server behavior: validate and forward to the HTTP gateway so
# auth/rate limiting/queueing stay centralized.
GATEWAY_ENDPOINT = os.getenv("GATEWAY_ENDPOINT", "http://localhost:8080/transactions")
API_KEY = os.getenv("API_KEY")  # optional
FORWARD_TIMEOUT = float(os.getenv("FORWARD_TIMEOUT", "2.5"))
HEARTBEAT_SECS = float(os.getenv("HEARTBEAT_SECS", "5.0"))  # interval to log throughput
METRICS_PORT = int(os.getenv("METRICS_PORT", "9106"))

REQUIRED_FIELDS = [
    "TransactionID",
    "TransactionAmt",
    "isFraud",
    "card1",
    "addr1",
    "addr2",
    "DeviceType",
    "TransactionDT",
]


def tx_to_dict(tx: transactions_pb2.Transaction) -> dict:
    """Convert proto message to a plain dict for HTTP forwarding."""
    return {
        "TransactionID": tx.TransactionID,
        "TransactionAmt": tx.TransactionAmt,
        "isFraud": tx.isFraud,
        "card1": tx.card1,
        "addr1": tx.addr1,
        "addr2": tx.addr2,
        "DeviceType": tx.DeviceType,
        "TransactionDT": tx.TransactionDT,
        "currency": tx.currency,
        "merchant_category": tx.merchant_category,
        "account_age_days": tx.account_age_days,
    }


def validate_transaction(tx_dict: dict):
    missing = [f for f in REQUIRED_FIELDS if f not in tx_dict]
    return missing

# Throughput counters to emit periodic heartbeats (best-effort).
forward_ok = 0
forward_err = 0
counter_lock = threading.Lock()
latency_total = 0.0  # cumulative latency seconds

# Prometheus counters
FORWARD_OK_COUNTER = Counter("grpc_forward_ok_total", "gRPC adapter: successful forwards to gateway")
FORWARD_ERR_COUNTER = Counter("grpc_forward_err_total", "gRPC adapter: failed forwards to gateway")
FORWARD_LATENCY = Histogram(
    "grpc_forward_latency_seconds",
    "gRPC adapter: time to forward a transaction to gateway",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2),
)

class TransactionServicer(transactions_pb2_grpc.TransactionServiceServicer):
    def StreamTransactions(self, request_iterator, context):
        global forward_ok, forward_err, latency_total
        for tx in request_iterator:
            tx_dict = tx_to_dict(tx)
            missing = validate_transaction(tx_dict)
            if missing:
                msg = f"Missing required fields: {missing}"
                print(f"[WARN] {msg} for tx={tx.TransactionID}")
                # Surface metadata but keep stream alive to process subsequent messages.
                context.set_trailing_metadata((("error", msg),))
                continue

            print(f"Received gRPC Transaction: {tx.TransactionID}, Amount: {tx.TransactionAmt}")

            headers = {"Content-Type": "application/json"}
            if API_KEY:
                headers["x-api-key"] = API_KEY
            start = time.monotonic()
            try:
                resp = requests.post(
                    GATEWAY_ENDPOINT, json=tx_dict, headers=headers, timeout=FORWARD_TIMEOUT
                )
                duration = time.monotonic() - start
                if resp.status_code >= 400:
                    with counter_lock:
                        forward_err += 1
                        latency_total += duration
                    FORWARD_ERR_COUNTER.inc()
                    FORWARD_LATENCY.observe(duration)
                    print(
                        f"[WARN] Gateway rejected tx={tx.TransactionID} "
                        f"status={resp.status_code} body={resp.text} latency={duration:.3f}s"
                    )
                else:
                    with counter_lock:
                        forward_ok += 1
                        latency_total += duration
                    FORWARD_OK_COUNTER.inc()
                    FORWARD_LATENCY.observe(duration)
                    print(
                        f"[INFO] Forwarded tx={tx.TransactionID} status={resp.status_code} latency={duration:.3f}s"
                    )
            except Exception as exc:
                duration = time.monotonic() - start
                with counter_lock:
                    forward_err += 1
                    latency_total += duration
                FORWARD_ERR_COUNTER.inc()
                FORWARD_LATENCY.observe(duration)
                print(
                    f"[ERROR] Failed to forward tx={tx.TransactionID} to gateway: {exc} latency={duration:.3f}s",
                    file=sys.stderr,
                )
        return transactions_pb2.Ack(message="Transactions received")


def heartbeat():
    # Periodically report forwarding throughput (success/error counts).
    global forward_ok, forward_err, latency_total
    last_ok = last_err = 0
    last_latency = 0.0
    while True:
        time.sleep(HEARTBEAT_SECS)
        with counter_lock:
            ok, err, lat = forward_ok, forward_err, latency_total
        delta_ok = ok - last_ok
        delta_err = err - last_err
        delta_count = delta_ok + delta_err
        delta_lat = lat - last_latency
        rate = delta_count / HEARTBEAT_SECS
        avg_latency = (delta_lat / delta_count) if delta_count > 0 else 0.0
        print(
            f"[HEARTBEAT] interval={HEARTBEAT_SECS}s forwarded={delta_ok} "
            f"errors={delta_err} rate={rate:.2f}/s avg_latency={avg_latency:.3f}s "
            f"total_ok={ok} total_err={err}"
        )
        last_ok, last_err, last_latency = ok, err, lat

def serve():
    # Start heartbeat reporter thread to log throughput without per-message acks.
    hb = threading.Thread(target=heartbeat, daemon=True)
    hb.start()
    # Expose Prometheus metrics for adapter counters.
    try:
        start_http_server(METRICS_PORT)
        print(f"gRPC adapter metrics exporter running on port {METRICS_PORT}")
    except Exception as exc:
        print(f"[WARN] Failed to start metrics exporter on port {METRICS_PORT}: {exc}", file=sys.stderr)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    transactions_pb2_grpc.add_TransactionServiceServicer_to_server(TransactionServicer(), server)
    server.add_insecure_port('[::]:50051')
    server.start()
    print("gRPC server listening on 50051")
    server.wait_for_termination()

if __name__ == "__main__":
    serve()
