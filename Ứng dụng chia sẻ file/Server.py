import socket
import threading
import json

# Server configuration
HOST = '127.0.0.1'
PORT = 55555

clients = {}  # {client_id: (conn, addr, p2p_port)}
client_files = {}  # {client_id: [files]}
file_lock = threading.Lock()

def handle_client(conn, addr):
    client_id = f"{addr[0]}:{addr[1]}"
    clients[client_id] = (conn, addr, None)
    print(f"New client connected: {client_id}")

    try:
        while True:
            data = conn.recv(1024).decode()
            if not data:
                break
            try:
                request = json.loads(data)
                print(f"Received from {client_id}: {request}")
            except json.JSONDecodeError as e:
                print(f"Invalid JSON from {client_id}: {e}")
                continue

            action = request.get("action")

            if action == "register_files":
                with file_lock:
                    client_files[client_id] = request.get("files", [])
                    clients[client_id] = (conn, addr, request.get("p2p_port"))
                print(f"Client {client_id} registered files: {client_files[client_id]}")

            elif action == "search_file":
                filename = request.get("filename")
                results = []
                with file_lock:
                    for cid, files in client_files.items():
                        if filename in files and cid != client_id:
                            client_addr = clients[cid][1]
                            p2p_port = clients[cid][2]
                            results.append({"client_id": cid, "ip": client_addr[0], "port": p2p_port})
                response = {"action": "search_results", "results": results}
                print(f"Sending to {client_id}: {response}")
                try:
                    conn.send(json.dumps(response).encode())
                except Exception as e:
                    print(f"Error sending to {client_id}: {e}")

            elif action == "request_file":
                target_client_id = request.get("target_client")
                if target_client_id in clients:
                    target_conn, _, _ = clients[target_client_id]
                    try:
                        target_conn.send(json.dumps({
                            "action": "file_request",
                            "filename": request.get("filename"),
                            "requester": client_id,
                            "requester_ip": addr[0],
                            "requester_port": request.get("p2p_port")
                        }).encode())
                        print(f"Forwarded file request to {target_client_id} for {request.get('filename')}")
                    except Exception as e:
                        print(f"Error forwarding to {target_client_id}: {e}")
                        conn.send(json.dumps({"action": "error", "message": f"Failed to forward request: {e}"}).encode())
                else:
                    print(f"Target client {target_client_id} not found")
                    conn.send(json.dumps({"action": "error", "message": "Target client not found"}).encode())

    except Exception as e:
        print(f"Error with client {client_id}: {e}")
    finally:
        with file_lock:
            if client_id in clients:
                del clients[client_id]
            if client_id in client_files:
                del client_files[client_id]
        conn.close()
        print(f"Client {client_id} disconnected")

def start_server():
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        server.bind((HOST, PORT))
        server.listen()
        print(f"Server started on {HOST}:{PORT}")
    except Exception as e:
        print(f"Error starting server: {e}")
        return

    while True:
        conn, addr = server.accept()
        thread = threading.Thread(target=handle_client, args=(conn, addr))
        thread.start()

if __name__ == "__main__":
    start_server()