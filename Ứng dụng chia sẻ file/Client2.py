import socket
import threading
import json
import os
import time
import queue

# Client configuration
SERVER_HOST = '127.0.0.1'
SERVER_PORT = 55555
CLIENT_PORT = 55557
FILES_DIR = "C:/Users/nguye/OneDrive/Máy tính/visual 2022/BTL lập trình mạng/Ứng dụng chia sẻ file/Client 2/shared_files"

def get_local_files():
    return [f for f in os.listdir(FILES_DIR) if os.path.isfile(os.path.join(FILES_DIR, f))]

def handle_server_connection(client_socket, input_queue):
    buffer = ""
    try:
        client_socket.settimeout(5)
        while True:
            try:
                data = client_socket.recv(1024).decode()
                if not data:
                    print("Server disconnected")
                    break
                buffer += data
                while True:
                    try:
                        response, index = json.JSONDecoder().raw_decode(buffer)
                        buffer = buffer[index:].lstrip()
                        action = response.get("action")
                        print(f"Received from server: {response}")

                        if action == "search_results":
                            results = response.get("results")
                            print("Search results:")
                            for result in results:
                                print(f"Client {result['client_id']} at {result['ip']}:{result['port']}")
                            if results:
                                input_queue.put(("request_file", results))
                            else:
                                print("No clients found with the requested file")
                                input_queue.put(("search_again", None))

                        elif action == "file_request":
                            filename = response.get("filename")
                            requester = response.get("requester")
                            requester_ip = response.get("requester_ip")
                            requester_port = response.get("requester_port")
                            print(f"Client {requester} requested file: {filename}")
                            threading.Thread(target=send_file, args=(filename, requester_ip, int(requester_port)), daemon=True).start()

                        elif action == "error":
                            print(f"Server error: {response.get('message')}")
                            input_queue.put(("search_again", None))

                    except json.JSONDecodeError:
                        break
            except socket.timeout:
                continue
            except Exception as e:
                print(f"Server connection error: {e}")
                break
    except Exception as e:
        print(f"Server connection error: {e}")
    finally:
        client_socket.close()
        input_queue.put(("search_again", None))

def send_file(filename, ip, port):
    file_path = os.path.join(FILES_DIR, filename)
    if not os.path.exists(file_path):
        print(f"File {filename} not found in {FILES_DIR}")
        return
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(10)
            print(f"Connecting to {ip}:{port} for sending {filename}")
            s.connect((ip, port))
            s.send((filename + '\n').encode())
            with open(file_path, 'rb') as f:
                print(f"Sending {filename} to {ip}:{port}")
                while True:
                    data = f.read(1024)
                    if not data:
                        break
                    s.send(data)
            print(f"Sent {filename} successfully")
    except Exception as e:
        print(f"Error sending file {filename}: {e}")

def receive_file(ip, port, filename):
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(15)
            print(f"Connecting to {ip}:{port} for receiving {filename}")
            s.connect((ip, port))
            s.send((filename + '\n').encode())
            save_path = os.path.join(FILES_DIR, f"downloaded_{filename}")
            with open(save_path, 'wb') as f:
                print(f"Receiving {filename} from {ip}:{port}")
                while True:
                    data = s.recv(1024)
                    if not data:
                        break
                    f.write(data)
            print(f"Received {filename} and saved as downloaded_{filename}")
    except Exception as e:
        print(f"Error receiving file {filename}: {e}")

def handle_p2p_server():
    p2p_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        p2p_server.bind(('0.0.0.0', CLIENT_PORT))
        p2p_server.listen(5)
        print(f"P2P server listening on port {CLIENT_PORT}")
    except Exception as e:
        print(f"Error binding P2P server on port {CLIENT_PORT}: {e}")
        return

    while True:
        try:
            conn, addr = p2p_server.accept()
            print(f"P2P connection from {addr}")
            try:
                data = conn.recv(1024).decode()
                filename = data.strip()
                print(f"Received file request for {filename} from {addr}")
                file_path = os.path.join(FILES_DIR, filename)
                if os.path.exists(file_path):
                    with open(file_path, 'rb') as f:
                        print(f"Sending {filename} to {addr}")
                        while True:
                            data = f.read(1024)
                            if not data:
                                break
                            conn.send(data)
                    print(f"Sent {filename} to {addr}")
                else:
                    print(f"File {filename} not found for {addr}")
            except Exception as e:
                print(f"Error in P2P server: {e}")
            finally:
                conn.close()
        except Exception as e:
            print(f"Error accepting P2P connection: {e}")

def start_client():
    max_retries = 3
    retry_delay = 2
    for attempt in range(max_retries):
        try:
            client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            print(f"Attempting to connect to server at {SERVER_HOST}:{SERVER_PORT} (Attempt {attempt + 1}/{max_retries})")
            client_socket.connect((SERVER_HOST, SERVER_PORT))

            files = get_local_files()
            print(f"Registering files: {files}")
            client_socket.send(json.dumps({
                "action": "register_files",
                "files": files,
                "p2p_port": CLIENT_PORT
            }).encode())

            p2p_thread = threading.Thread(target=handle_p2p_server)
            p2p_thread.daemon = True
            p2p_thread.start()

            input_queue = queue.Queue()
            server_thread = threading.Thread(target=handle_server_connection, args=(client_socket, input_queue))
            server_thread.daemon = True
            server_thread.start()

            last_filename = None
            while True:
                try:
                    action, data = input_queue.get(timeout=60)  # Tăng timeout
                    print(f"Queue action received: {action}")
                    if action == "search_again":
                        print("Prompting for input...")
                        filename = input("Enter filename to search (or 'exit' to quit): ").strip()
                        if filename.lower() == 'exit':
                            break
                        if filename != last_filename and not filename.startswith('127.0.0.1'):
                            try:
                                client_socket.send(json.dumps({
                                    "action": "search_file",
                                    "filename": filename,
                                    "p2p_port": CLIENT_PORT
                                }).encode())
                                print(f"Sent search request for {filename}")
                                last_filename = filename
                            except Exception as e:
                                print(f"Error sending search request: {e}")
                                input_queue.put(("search_again", None))
                        else:
                            print("Invalid filename or same as previous search. Please try again.")
                            input_queue.put(("search_again", None))

                    elif action == "request_file":
                        results = data
                        while True:
                            target_client = input("Enter client ID to request file from: ").strip()
                            print(f"Entered client ID: {target_client}")
                            if not target_client:
                                print("Client ID cannot be empty. Please try again.")
                                continue
                            filename = input("Enter filename to request: ").strip()
                            print(f"Entered filename: {filename}")
                            if not filename:
                                print("Filename cannot be empty. Please try again.")
                                continue
                            target = next((r for r in results if r["client_id"] == target_client), None)
                            if target:
                                try:
                                    request = {
                                        "action": "request_file",
                                        "target_client": target_client,
                                        "filename": filename,
                                        "p2p_port": CLIENT_PORT
                                    }
                                    print(f"Sending request: {request}")
                                    client_socket.send(json.dumps(request).encode())
                                    print(f"Waiting for server to forward request for {filename}...")
                                    time.sleep(4)
                                    print(f"Attempting to receive {filename} from {target['ip']}:{target['port']}")
                                    receive_file(target["ip"], int(target["port"]), filename)
                                    print("File transfer completed, ready for next search")
                                    input_queue.put(("search_again", None))
                                    break
                                except Exception as e:
                                    print(f"Error during file request or transfer: {e}")
                                    input_queue.put(("search_again", None))
                                    break
                            else:
                                print(f"Invalid client ID: {target_client}. Please try again.")
                                # Tiếp tục vòng lặp để nhập lại

                except queue.Empty:
                    print("No response from server, retrying...")
                    input_queue.put(("search_again", None))

            client_socket.close()
            break

        except ConnectionRefusedError as e:
            print(f"Error connecting to server: {e}. Retrying in {retry_delay} seconds...")
            time.sleep(retry_delay)
            if attempt == max_retries - 1:
                print("Max retries reached. Please ensure the server is running and try again.")
                input("Press any key to continue . . .")
                return
        except Exception as e:
            print(f"Error starting client: {e}")
            input("Press any key to continue . . .")
            return

if __name__ == "__main__":
    if not os.path.exists(FILES_DIR):
        os.makedirs(FILES_DIR)
    start_client()