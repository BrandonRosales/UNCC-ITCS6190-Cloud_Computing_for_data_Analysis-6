import socket
import json
import time
import random
import os
import threading
from faker import Faker

fake = Faker()

# Generate a random ride event
def generate_ride_event():
    return {
        "trip_id": fake.uuid4(),
        "driver_id": random.randint(1, 100),
        "distance_km": round(random.uniform(1, 50), 2),
        "fare_amount": round(random.uniform(5, 150), 2),
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }

# Start streaming using socket
def start_streaming(host="localhost", port=None):
    host = os.getenv("STREAM_BIND_HOST", "0.0.0.0") if host == "localhost" else host
    port = int(os.getenv("STREAM_PORT", "9999")) if port is None else port
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    try:
        server_socket.bind((host, port))
    except OSError as exc:
        print(f"Unable to bind to {host}:{port}. Another process may already be using the port.")
        raise exc
    server_socket.listen(5)  # Increase backlog to allow multiple connections
    print(f"Streaming data to {host}:{port}...")

    # Serve each client in its own thread so every consumer (task1, task2, task3)
    # receives the full stream concurrently instead of only the first connection.
    while True:
        try:
            conn, addr = server_socket.accept()
            print(f"New client connected: {addr}")
            thread = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
            thread.start()
        except Exception as e:
            print(f"Error accepting connection: {e}")


# Send a continuous stream of ride events to a single connected client.
def handle_client(conn, addr):
    with conn:
        while True:
            try:
                ride_event = generate_ride_event()
                conn.send((json.dumps(ride_event) + "\n").encode("utf-8"))
                print(f"Sent to {addr}:", ride_event)
                time.sleep(1)
            except (BrokenPipeError, ConnectionResetError):
                print(f"Client {addr} disconnected.")
                break

if __name__ == "__main__":
    start_streaming()
