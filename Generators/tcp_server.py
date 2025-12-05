"""
TCP server that accepts newline-delimited JSON transactions, validates required
fields, and forwards to the FastAPI gateway via HTTP so auth/rate limiting/queue
handling stay centralized.
"""

import json
import os
import socket
import sys
from datetime import datetime
from typing import Dict, Tuple

import requests

# ----------------------------
# Environment / Config
# ----------------------------

# Host/IP on which the TCP server will listen (default: localhost)
HOST = os.getenv("TX_HOST", "localhost")

# Port number for incoming TCP connections
PORT = int(os.getenv("TX_PORT", "5050"))

# HTTP endpoint of the FastAPI gateway that receives validated transactions
GATEWAY_ENDPOINT = os.getenv("GATEWAY_ENDPOINT", "http://localhost:8080/transactions")

# Optional API key for authentication when forwarding to the gateway
API_KEY = os.getenv("API_KEY")

# Timeout (seconds) for HTTP POST requests when forwarding to the gateway
FORWARD_TIMEOUT = float(os.getenv("FORWARD_TIMEOUT", "2.5"))

# Required fields that each incoming transaction must contain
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


def validate_transaction(tx: Dict) -> Tuple[bool, list]:
    """
    Check if the transaction contains all required fields.
    
    Returns:
        (True, [])            → if all required fields exist
        (False, missing_list) → list of missing fields
    """
    missing = [f for f in REQUIRED_FIELDS if f not in tx]
    if missing:
        return False, missing
    return True, []


def forward_to_gateway(tx: Dict):
    """
    Sends the validated transaction to the FastAPI gateway using HTTP POST.

    - Centralizes rate limiting, authentication, and queue handling in the gateway.
    - Logs warnings for non-2xx responses. It logged to stdout.
    - Logs errors for network-level issues.
    """
    headers = {"Content-Type": "application/json"}

    # Add API key header only if provided
    if API_KEY:
        headers["x-api-key"] = API_KEY

    try:
        # Send transaction to HTTP gateway
        resp = requests.post(
            GATEWAY_ENDPOINT,
            json=tx,
            headers=headers,
            timeout=FORWARD_TIMEOUT
        )

        # Log failed API responses (4xx/5xx)
        if resp.status_code >= 400:
            print(
                f"[WARN] Gateway rejected tx={tx.get('TransactionID')} "
                f"status={resp.status_code} body={resp.text}"
            )

    except Exception as exc:
        # Network failure or timeout → print to stderr
        print(
            f"[ERROR] Failed to forward tx={tx.get('TransactionID')} to gateway: {exc}",
            file=sys.stderr,
        )


def handle_client(conn: socket.socket, addr):
    """
    Handles a single connected TCP client.

    - Receives newline-delimited JSON objects.
    - Buffers partial reads until a newline is found.
    - Validates each JSON transaction.
    - Forwards valid data to the FastAPI gateway.
    """

    print(f"Connected by {addr}")
    buffer = ""  # Buffer for handling partial reads

    while True:
        data = conn.recv(1024)   # Read bytes from the client

        # If no data, client has closed the connection
        if not data:
            break

        # Decode and accumulate into the buffer
        buffer += data.decode()

        # Process complete lines (newline-delimited JSON)
        while "\n" in buffer:
            line, buffer = buffer.split("\n", 1)

            # Attempt to parse JSON
            try:
                tx = json.loads(line)
            except json.JSONDecodeError:
                print("Malformed JSON:", line)
                continue

            # Validate required fields
            valid, missing = validate_transaction(tx)
            if not valid:
                print(f"Invalid transaction, missing fields: {missing}")
                continue

            # Log basic transaction details for observability
            print(
                f"[{datetime.now()}] TransactionID: {tx['TransactionID']}, "
                f"Amount: {tx['TransactionAmt']}, isFraud: {tx['isFraud']}"
            )

            # Forward validated data to FastAPI gateway
            forward_to_gateway(tx)


def main():
    """
    Starts the TCP server and accepts clients in a simple blocking loop.

    Note:
    - This version is single-threaded.
    - For real load, wrap handle_client with threads or use asyncio.
    """
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind((HOST, PORT))   # Bind to host/port
        s.listen()             # Start listening for connections

        print(f"Server listening on {HOST}:{PORT}")

        # Accept loop — handles one client at a time
        while True:
            conn, addr = s.accept()
            handle_client(conn, addr)


if __name__ == "__main__":
    main()
