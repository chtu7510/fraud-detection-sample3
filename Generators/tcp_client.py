# ============================================================
# Imports
# ============================================================
import socket        # Used to create TCP/UDP sockets for sending transactions
import json          # Serializes Python dict transactions into JSON strings
import time          # Controls pacing of outgoing transactions (TPS)
import os            # Reads configuration from environment variables
import threading     # Creates worker threads for high-throughput sending
import queue         # Thread-safe queue used to distribute transactions to workers
import numpy as np   # Used to add synthetic metadata (merchant category, account age)
import requests      # HTTP client library for sending transactions when TRANSPORT="HTTP"

# Project-specific modules for data generation
from utils.data_loader import (
    train_amounts, overall_fraud_ratio, account_list,
    merchant_list, device_list, location_list
)
from utils.generator import generate_transaction_with_timestamp   # Base transaction generator


# ============================================================
# Configuration
# ============================================================
# Host/IP of the receiving server (TCP/UDP)
HOST = os.getenv("TX_HOST", "localhost")

# Port number for sending transactions
PORT = int(os.getenv("TX_PORT", 5050))

# Number of transactions per second to generate
TPS = int(os.getenv("TPS", 100))

# Number of worker threads that will send transactions concurrently
NUM_WORKERS = int(os.getenv("NUM_WORKERS", 5))

# Transport layer for sending: "TCP", "UDP", or "HTTP"
TRANSPORT = os.getenv("TRANSPORT", "TCP")

# If using HTTP mode, this is the FastAPI Gateway endpoint
HTTP_ENDPOINT = os.getenv("HTTP_ENDPOINT", "http://localhost:8080/transactions")

# Optional API key passed to the gateway
API_KEY = os.getenv("API_KEY")


# ============================================================
# Socket Setup
# ============================================================
def create_socket():
    """
    Create a socket depending on the selected transport protocol.
    - TCP: create and connect to server
    - UDP: create datagram socket (connectionless)
    - HTTP: returns None because HTTP uses the requests library instead
    """

    if TRANSPORT == "TCP":
        # Create a TCP socket and connect to the server
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect((HOST, PORT))
        return sock

    if TRANSPORT == "UDP":
        # UDP is connectionless → no connect() call
        return socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    # HTTP mode does not use sockets at all
    return None


# Create socket or HTTP session depending on mode
sock = create_socket()
session = requests.Session() if TRANSPORT == "HTTP" else None


# ============================================================
# Transaction Queue
# ============================================================
# Queue used to distribute transaction payloads to worker threads
TX_QUEUE = queue.Queue()


# ============================================================
# Transaction Sender
# ============================================================
def send_tx(tx):
    """
    Sends a transaction using the configured transport layer.
    Supports:
    - TCP (sendall)
    - UDP (sendto)
    - HTTP (POST)
    """

    # Convert Python dict → JSON string and append newline delimiter
    msg = json.dumps(tx) + "\n"

    if TRANSPORT == "TCP":
        # sendall() ensures the entire message is transmitted
        sock.sendall(msg.encode())

    elif TRANSPORT == "UDP":
        # UDP requires specifying (host, port) in each send
        sock.sendto(msg.encode(), (HOST, PORT))

    elif TRANSPORT == "HTTP":
        # Prepare headers for FastAPI Gateway
        headers = {"Content-Type": "application/json"}
        if API_KEY:
            headers["x-api-key"] = API_KEY

        # Fire-and-forget POST → ignore response body for speed
        session.post(HTTP_ENDPOINT, data=msg, headers=headers, timeout=2)

    else:
        raise ValueError(f"Unsupported transport: {TRANSPORT}")


# ============================================================
# Worker Thread
# ============================================================
def worker():
    """
    Worker thread function.
    Continuously consumes transactions from the queue and sends them.
    """

    while True:
        tx = TX_QUEUE.get()   # Block until a transaction becomes available

        if tx is None:
            # None is used as a sentinel value to stop the worker
            break

        send_tx(tx)
        TX_QUEUE.task_done()  # Notify the queue that this item is processed


# Start all worker threads (daemon=True means they exit when main thread exits)
threads = [threading.Thread(target=worker, daemon=True) for _ in range(NUM_WORKERS)]
for t in threads:
    t.start()


# ============================================================
# Transaction Generator
# ============================================================
def generate_transaction():
    """
    Generate a single synthetic transaction.
    Extends the base transaction with extra metadata fields.
    """

    # Base transaction from your generator
    tx = generate_transaction_with_timestamp(
        train_amounts, overall_fraud_ratio, account_list,
        merchant_list, device_list, location_list
    )

    # Add additional metadata for realism
    tx.update({
        "currency": "USD",
        "merchant_category": np.random.choice(["grocery", "electronics", "travel"]),
        "account_age_days": np.random.randint(30, 3650)  # 1 month to ~10 years
    })

    return tx


# ============================================================
# Main Streaming Loop
# ============================================================
def stream_transactions():
    """
    Continuously generate synthetic transactions and push them into TX_QUEUE.
    Sends at the configured rate (TPS).
    """

    interval = 1 / TPS   # Time gap between two transactions

    while True:
        tx = generate_transaction()
        TX_QUEUE.put(tx)  # Add to worker queue
        time.sleep(interval)


# ============================================================
# Entry Point
# ============================================================
if __name__ == "__main__":
    try:
        # Start generating and streaming transactions
        stream_transactions()

    except KeyboardInterrupt:
        print("Stopping transaction stream...")

        # Gracefully stop all worker threads
        for _ in range(NUM_WORKERS):
            TX_QUEUE.put(None)  # Send sentinel stop value

        for t in threads:
            t.join()

        # Close socket if one exists (TCP/UDP)
        if sock:
            sock.close()
