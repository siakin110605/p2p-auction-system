import socket
import os
import threading
import random
import time
import struct
from collections import deque
from datetime import datetime
from threading import Lock

from flask import Flask, jsonify, render_template, request

import messages

# ==================== CONNECTION SETTINGS ====================

HOST = '127.0.0.1'  # Auction Server IP
PORT = 5000          # Auction Server port

# ==================== GLOBAL STATE ====================

token = None          # token_id received after login
username = None       # our own username, set on login
peer_port = None      # TCP port our peer server listens on
web_port = None        # HTTP port the dashboard is served on
logged_in = False
running = True
bid_thread_started = False  # guards against starting a second auto_bid_loop across logins

profile = {'reputation_score': 1.0, 'num_auctions_seller': 0, 'num_auctions_bidder': 0}

server_lock = threading.Lock()  # protects the shared TCP connection to the auction server

# Rolling activity feed shown on the dashboard
activity_log = deque(maxlen=200)
activity_log_lock = Lock()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
REPO_ROOT = os.path.dirname(BASE_DIR)
SHARED_DIR = None  # resolved once peer_port is known, see main()

_object_counter = [1]
_object_counter_lock = Lock()

client = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client.connect((HOST, PORT))
print(f"[CONNECTED] Connected to Auction Server at {HOST}:{PORT}")


def log_event(message):
    """Append a timestamped line to the in-memory activity feed used by the dashboard."""
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {message}"
    with activity_log_lock:
        activity_log.append(line)


def send_to_server(message):
    with server_lock:
        client.sendall(message.encode())
        data = client.recv(4096).decode()
    return data


# ==================== GO-BACK-N OVER UDP (SELLER SIDE) ====================
# File transfer between peers happens over UDP with Go-Back-N instead of plain TCP:
# window=3, packet=64 bytes, timeout=2s, header = seq_num (4B) + total_packets (4B).

GBN_WINDOW = 3
GBN_PACKET_SIZE = 64
GBN_TIMEOUT = 2.0
GBN_HEADER_FORMAT = "!II"
GBN_HEADER_SIZE = struct.calcsize(GBN_HEADER_FORMAT)


def gbn_send_file(file_data: bytes, buyer_ip: str, buyer_udp_port: int):
    """Sends a file over UDP using Go-Back-N: retransmits from the oldest un-ACKed
    packet whenever an ACK isn't received within GBN_TIMEOUT.
    """
    chunks = []
    for i in range(0, len(file_data), GBN_PACKET_SIZE):
        chunks.append(file_data[i:i + GBN_PACKET_SIZE])

    total_packets = len(chunks)
    print(f"[GBN SENDER] Sending {total_packets} packets to {buyer_ip}:{buyer_udp_port}")

    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.settimeout(GBN_TIMEOUT)

    base = 0
    next_seq = 0

    while base < total_packets:
        while next_seq < base + GBN_WINDOW and next_seq < total_packets:
            header = struct.pack(GBN_HEADER_FORMAT, next_seq, total_packets)
            packet = header + chunks[next_seq]
            udp_sock.sendto(packet, (buyer_ip, buyer_udp_port))
            print(f"[GBN SENDER] Sent packet seq={next_seq}")
            next_seq += 1

        try:
            ack_data, _ = udp_sock.recvfrom(1024)
            ack_num = struct.unpack("!I", ack_data)[0]
            print(f"[GBN SENDER] Received ACK={ack_num}")

            if ack_num >= base:
                base = ack_num + 1

        except socket.timeout:
            print(f"[GBN SENDER] Timeout! Retransmitting from seq={base}")
            next_seq = base

    udp_sock.close()
    print(f"[GBN SENDER] File transmission complete ({total_packets} packets)")


def gbn_receive_file(udp_port: int) -> bytes:
    """
    Receives a file over UDP using Go-Back-N (buyer side).
    Only accepts in-order packets and simulates an unreliable network:
    20% chance of dropping an incoming packet, 80% chance of actually sending the ACK.
    """
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.bind(('', udp_port))
    udp_sock.settimeout(10.0)

    received_packets = {}
    expected_seq = 0
    total_packets = None
    sender_addr = None

    print(f"[GBN RECEIVER] Listening on UDP port {udp_port}")

    while total_packets is None or expected_seq < total_packets:
        try:
            packet, addr = udp_sock.recvfrom(GBN_HEADER_SIZE + GBN_PACKET_SIZE + 10)
            sender_addr = addr

            seq_num, tot = struct.unpack(GBN_HEADER_FORMAT, packet[:GBN_HEADER_SIZE])
            payload = packet[GBN_HEADER_SIZE:]
            total_packets = tot

            if random.random() < 0.2:
                print(f"[GBN RECEIVER] DROP packet seq={seq_num} (simulated loss)")
                continue

            if seq_num == expected_seq:
                received_packets[seq_num] = payload
                expected_seq += 1
                print(f"[GBN RECEIVER] Accepted packet seq={seq_num}")

                if random.random() < 0.8:
                    ack = struct.pack("!I", seq_num)
                    udp_sock.sendto(ack, sender_addr)
                    print(f"[GBN RECEIVER] Sent ACK={seq_num}")
                else:
                    print(f"[GBN RECEIVER] ACK LOST for seq={seq_num} (simulated)")
            else:
                print(f"[GBN RECEIVER] OUT-OF-ORDER seq={seq_num}, expected={expected_seq}")
                if expected_seq > 0:
                    ack = struct.pack("!I", expected_seq - 1)
                    udp_sock.sendto(ack, sender_addr)

        except socket.timeout:
            print("[GBN RECEIVER] Timeout waiting for packets")
            break

    udp_sock.close()

    file_data = b""
    for i in range(total_packets if total_packets else 0):
        file_data += received_packets.get(i, b"")

    print(f"[GBN RECEIVER] File reconstruction complete ({len(file_data)} bytes)")
    return file_data


# ==================== PEER SERVER (INCOMING CONNECTIONS) ====================

def start_udp_confirm_listener(port):
    """Listens for CONFIRM_PURCHASE from a buyer over UDP (peer-to-peer confirmation)."""
    udp_confirm_port = port + 2000
    udp_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_sock.bind(('127.0.0.1', udp_confirm_port))
    udp_sock.settimeout(2)
    print(f"[PEER UDP] Listening for purchase confirmations on UDP port {udp_confirm_port}")

    while running:
        try:
            data, addr = udp_sock.recvfrom(1024)
            message = data.decode()
            if message.startswith(messages.CONFIRM_PURCHASE):
                parts = message.split()
                object_id = parts[1] if len(parts) > 1 else "unknown"
                bid = parts[2] if len(parts) > 2 else "0"
                print(f"[SELLER UDP] Buyer at {addr} confirmed purchase of {object_id} at price {bid}")
        except socket.timeout:
            continue
        except Exception as e:
            if running:
                print(f"[PEER UDP ERROR] {e}")

    udp_sock.close()


def start_peer_server(port):
    peer_server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    peer_server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    peer_server.bind(('127.0.0.1', port))
    peer_server.listen()
    print(f"[PEER SERVER] Listening on port {port}")

    while running:
        try:
            peer_server.settimeout(2)
            try:
                conn, addr = peer_server.accept()
            except socket.timeout:
                continue

            threading.Thread(target=handle_peer_connection, args=(conn, addr), daemon=True).start()

        except Exception as e:
            if running:
                print(f"[PEER SERVER ERROR] {e}")


def handle_peer_connection(conn, addr):
    """Handles an incoming connection from another peer or from the server."""
    try:
        data = conn.recv(4096).decode()
        if not data:
            conn.close()
            return

        # --- CHECK_ACTIVE: the server checking whether we're still online ---
        if data.startswith(messages.CHECK_ACTIVE):
            conn.sendall(b"ACTIVE")
            conn.close()
            return

        # --- REQUEST_FILE: a buyer asking for a file (we are the seller) ---
        elif data.startswith(messages.REQUEST_FILE):
            parts = data.split()
            object_id = parts[1] if len(parts) > 1 else "Object_01"
            buyer_udp_port = int(parts[2]) if len(parts) > 2 else 7000

            file_path = os.path.join(SHARED_DIR, f"{object_id}.txt")
            if os.path.exists(file_path):
                with open(file_path, "rb") as f:
                    file_data = f.read()

                conn.sendall(b"STARTING_GBN")
                conn.close()  # the TCP handshake is done, the transfer itself goes over UDP

                print(f"[SELLER] Starting GBN transfer of {object_id}.txt to {addr[0]}:{buyer_udp_port}")
                gbn_send_file(file_data, addr[0], buyer_udp_port)

                os.remove(file_path)
                print(f"[SELLER] Removed {object_id}.txt from shared_directory")
                log_event(f"Sent {object_id} to buyer")

                if token:
                    try:
                        notify_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                        notify_sock.settimeout(5)
                        notify_sock.connect((HOST, PORT))
                        notify_sock.sendall(
                            f"{messages.NOTIFY_SERVER_PURCHASE} {token} {object_id} seller_done".encode()
                        )
                        srv_response = notify_sock.recv(1024).decode()
                        notify_sock.close()
                        print(f"[SELLER] Server notified of successful file transfer: {srv_response}")
                    except Exception as e:
                        print(f"[SELLER] Could not notify server: {e}")
            else:
                conn.sendall(b"FILE_NOT_FOUND")
                conn.close()
                print(f"[SELLER] File {object_id}.txt not found!")
            return

        # --- AUCTION_WON: the server telling us we won ---
        elif data.startswith(messages.AUCTION_WON):
            parts = data.split()
            object_id = parts[1]
            final_bid = parts[2]
            seller_ip = parts[3]
            seller_port = int(parts[4])

            print(f"\n{'=' * 40}")
            print(f"  YOU WON THE AUCTION!")
            print(f"  Object: {object_id}")
            print(f"  Price: {final_bid}")
            print(f"  Seller: {seller_ip}:{seller_port}")
            print(f"{'=' * 40}")
            log_event(f"Won auction for {object_id} at {final_bid}")

            # 70% chance to go through with the purchase, 30% chance to cancel.
            if random.random() < 0.7:
                print(f"[BUYER] Proceeding with purchase (70% chance) of {object_id}")
                threading.Thread(
                    target=complete_purchase,
                    args=(seller_ip, seller_port, object_id, final_bid),
                    daemon=True
                ).start()
            else:
                print(f"[BUYER] CANCELLING purchase (30% chance) of {object_id}")
                log_event(f"Cancelled purchase of {object_id}")
                if token:
                    cancel_response = send_to_server(
                        f"{messages.NOTIFY_SERVER_PURCHASE} {token} {object_id} false"
                    )
                    print(f"[BUYER] Server notified of cancellation: {cancel_response}")

        # --- AUCTION_SOLD: our item sold ---
        elif data.startswith(messages.AUCTION_SOLD):
            parts = data.split()
            object_id = parts[1]
            final_bid = parts[2]
            buyer_name = parts[3]

            print(f"\n{'=' * 40}")
            print(f"  YOUR ITEM WAS SOLD!")
            print(f"  Object: {object_id}")
            print(f"  Price: {final_bid}")
            print(f"  Buyer: {buyer_name}")
            print(f"{'=' * 40}")
            log_event(f"{object_id} sold to {buyer_name} for {final_bid}")

        # --- AUCTION_CANCELLED: the auction was cancelled ---
        elif data.startswith(messages.AUCTION_CANCELLED):
            parts = data.split()
            object_id = parts[1] if len(parts) > 1 else "unknown"
            print(f"\n[NOTICE] Auction for {object_id} has been CANCELLED (seller disconnected)")
            log_event(f"Auction for {object_id} was cancelled")

        # --- AUCTION_ENDED_NO_BIDS ---
        elif data.startswith(messages.AUCTION_ENDED_NO_BIDS):
            parts = data.split()
            object_id = parts[1] if len(parts) > 1 else "unknown"
            print(f"\n[NOTICE] Auction for {object_id} ended with no bids")
            log_event(f"Auction for {object_id} ended with no bids")

        # --- BID_UPDATE: a new highest bid ---
        elif data.startswith(messages.BID_UPDATE):
            parts = data.split()
            object_id = parts[1]
            new_bid = parts[2]
            bidder = parts[3] if len(parts) > 3 else "unknown"
            print(f"[BID UPDATE] {object_id}: new highest bid {new_bid} by {bidder}")
            log_event(f"New highest bid on {object_id}: {new_bid} by {bidder}")

        else:
            print(f"[PEER] Unknown message: {data}")

    except Exception as e:
        print(f"[PEER CONN ERROR] {e}")
    finally:
        try:
            conn.close()
        except Exception:
            pass


# ==================== TRANSACTION (BUYER SIDE) ====================

def complete_purchase(seller_ip, seller_port, object_id, bid):
    """
    Buyer side of a completed sale:
      1. TCP request to the seller carrying our UDP port
      2. Receive the file over UDP via Go-Back-N
      3. Send a UDP confirmation to the seller
      4. Tell the auction server the purchase succeeded (or failed)
    """
    try:
        time.sleep(1)  # give the seller a moment to be ready

        udp_receive_port = peer_port + 1000

        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(10)
        s.connect((seller_ip, seller_port))
        s.sendall(f"{messages.REQUEST_FILE} {object_id} {udp_receive_port}".encode())

        response = s.recv(1024).decode()
        s.close()

        if response == "FILE_NOT_FOUND":
            print(f"[BUYER] Seller does not have {object_id} file!")
            return

        if response != "STARTING_GBN":
            print(f"[BUYER] Unexpected response from seller: {response}")
            return

        print(f"[BUYER] Starting GBN reception on UDP port {udp_receive_port}")
        file_data = gbn_receive_file(udp_receive_port)

        if not file_data:
            print(f"[BUYER] Failed to receive file for {object_id}")
            if token:
                try:
                    send_to_server(f"{messages.NOTIFY_SERVER_PURCHASE} {token} {object_id} false")
                except Exception:
                    pass
            return

        save_path = os.path.join(SHARED_DIR, f"{object_id}.txt")
        with open(save_path, "wb") as f:
            f.write(file_data)
        print(f"[BUYER] File saved to shared_directory/{object_id}.txt")

        # Peer-to-peer confirmation goes over UDP.
        confirm_msg = f"{messages.CONFIRM_PURCHASE} {object_id} {bid}".encode()
        udp_confirm = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        seller_udp_confirm_port = seller_port + 2000
        udp_confirm.sendto(confirm_msg, (seller_ip, seller_udp_confirm_port))
        udp_confirm.close()
        print(f"[BUYER] Sent UDP confirmation to seller at {seller_ip}:{seller_udp_confirm_port}")

        if token:
            srv_response = send_to_server(
                f"{messages.NOTIFY_SERVER_PURCHASE} {token} {object_id} true"
            )
            print(f"[BUYER] Server notified (success): {srv_response}")

        print(f"[BUYER] Transaction complete for {object_id}!")
        log_event(f"Purchase of {object_id} complete")

    except Exception as e:
        print(f"[BUYER] Transaction error: {e}")
        if token:
            try:
                send_to_server(f"{messages.NOTIFY_SERVER_PURCHASE} {token} {object_id} false")
            except Exception:
                pass


# ==================== ITEM / INVENTORY HELPERS ====================

def _next_object_id():
    with _object_counter_lock:
        n = _object_counter[0]
        _object_counter[0] += 1
    return f"Object_P{peer_port}_{n:02d}"


def _init_object_counter():
    """Starts numbering new items after whatever this peer already has on disk,
    so manually listed items never collide with the seeded/auto-generated ones."""
    prefix = f"Object_P{peer_port}_"
    max_n = 0
    if os.path.isdir(SHARED_DIR):
        for fname in os.listdir(SHARED_DIR):
            if fname.startswith(prefix) and fname.endswith(".txt"):
                num_part = fname[len(prefix):-4]
                if num_part.isdigit():
                    max_n = max(max_n, int(num_part))
    _object_counter[0] = max_n + 1


def create_item_file(description, start_bid, auction_duration):
    """Writes a new item file into shared_directory and returns its object_id."""
    object_id = _next_object_id()
    content = (
        f"object_id: {object_id}\n"
        f"description: {description}\n"
        f"start_bid: {start_bid}\n"
        f"auction_duration: {auction_duration}"
    )
    file_path = os.path.join(SHARED_DIR, f"{object_id}.txt")
    with open(file_path, "w") as f:
        f.write(content)
    return object_id


def list_items():
    """Lists everything currently in shared_directory, tagged with whether it's
    one of our own items (for sale) or something we bought from someone else."""
    if not os.path.isdir(SHARED_DIR):
        return []

    prefix = f"Object_P{peer_port}_"
    items = []
    for filename in sorted(os.listdir(SHARED_DIR)):
        if not filename.endswith(".txt"):
            continue
        filepath = os.path.join(SHARED_DIR, filename)
        try:
            with open(filepath, "r") as f:
                content = f.read()
        except OSError:
            continue

        fields = {}
        for line in content.strip().split("\n"):
            if ":" in line:
                key, value = line.split(":", 1)
                fields[key.strip()] = value.strip()

        items.append({
            'object_id': fields.get('object_id', filename[:-4]),
            'description': fields.get('description', ''),
            'start_bid': fields.get('start_bid', ''),
            'auction_duration': fields.get('auction_duration', ''),
            'mine': filename.startswith(prefix),
        })
    return items


def load_and_send_items():
    """Requests an auction for every item currently sitting in shared_directory."""
    if not os.path.exists(SHARED_DIR):
        return

    for filename in os.listdir(SHARED_DIR):
        if filename.endswith(".txt"):
            filepath = os.path.join(SHARED_DIR, filename)
            with open(filepath, "r") as f:
                content = f.read()

            fields = {}
            for line in content.strip().split("\n"):
                if ":" in line:
                    key, value = line.split(":", 1)
                    fields[key.strip()] = value.strip()

            metadata = (
                f"object_id: {fields.get('object_id', 'unknown')}; "
                f"description: {fields.get('description', 'no desc')}; "
                f"start_bid: {fields.get('start_bid', '0')}; "
                f"auction_duration: {fields.get('auction_duration', '60')}"
            )

            response = send_to_server(f"{messages.REQUEST_AUCTION} {token} {metadata}")
            print(f"[ITEMS] Sent {filename}: {response}")


def refresh_profile():
    """Pulls our own reputation/stats from the server."""
    global profile
    if not token:
        return
    resp = send_to_server(f"{messages.GET_PROFILE} {token}")
    if resp.startswith("PROFILE"):
        parts = resp.split()
        profile = {
            'reputation_score': float(parts[2]),
            'num_auctions_seller': int(parts[3]),
            'num_auctions_bidder': int(parts[4]),
        }


# ==================== AUCTION STATE (SHARED BY UI + AUTO-BID) ====================

def fetch_auction_slots():
    """Fetches and parses the current state of both auction slots from the server."""
    slots = [{'slot_id': i, 'active': False} for i in range(2)]

    response = send_to_server(messages.GET_CURRENT)
    if not response:
        return slots

    for slot_response in response.split(" | "):
        slot_response = slot_response.strip()
        if not slot_response.startswith("AUCTION_"):
            continue

        slot_parts = slot_response.split(maxsplit=2)
        slot_id = int(slot_parts[0].split("_")[1])
        object_id = slot_parts[1] if len(slot_parts) > 1 else "unknown"
        description = slot_parts[2] if len(slot_parts) > 2 else ""

        details_response = send_to_server(f"{messages.GET_DETAILS} {slot_id}")
        if not details_response.startswith("DETAILS"):
            continue

        det_parts = details_response.split()
        slots[slot_id] = {
            'slot_id': slot_id,
            'active': True,
            'object_id': object_id,
            'description': description,
            'seller_token': det_parts[2],
            'current_bid': float(det_parts[3]),
            'remaining': float(det_parts[4]),
            'duration': float(det_parts[5]),
        }

    return slots


# ==================== AUTOMATIC ITEM GENERATION ====================

def auto_generate_objects():
    while running and logged_in:
        wait_time = random.random() * 120

        elapsed = 0
        while elapsed < wait_time and running and logged_in:
            time.sleep(1)
            elapsed += 1

        if not running or not logged_in:
            break

        descriptions = ["Phone", "Laptop", "Tablet", "Camera", "Watch",
                        "Headphones", "Speaker", "Monitor", "Keyboard", "Mouse"]
        description = random.choice(descriptions)
        start_bid = random.randint(10, 500)
        auction_duration = random.randint(30, 120)

        object_id = create_item_file(description, start_bid, auction_duration)
        print(f"\n[AUTO-GEN] Created {object_id}: {description}, start_bid={start_bid}, duration={auction_duration}s")

        if token and logged_in:
            metadata = (
                f"object_id: {object_id}; description: {description}; "
                f"start_bid: {start_bid}; auction_duration: {auction_duration}"
            )
            response = send_to_server(f"{messages.REQUEST_AUCTION} {token} {metadata}")
            print(f"[AUTO-GEN] Server response: {response}")
            log_event(f"Auto-listed {object_id} ({description}, start bid {start_bid})")


# ==================== AUTOMATIC BIDDING ====================

def auto_bid_loop():
    """
    Checks both auction slots roughly once a minute. For each active slot we don't
    own, there's a 60% chance we're interested; if so we raise the bid by up to 10%,
    or up to 20% once we're inside the last 10% of the auction's duration.
    """
    while running:
        time.sleep(60)

        if not logged_in or not token:
            continue

        try:
            for slot in fetch_auction_slots():
                if not slot['active']:
                    continue
                if slot['seller_token'] == token:
                    continue  # never bid on our own item
                if slot['remaining'] <= 0:
                    continue
                if random.random() >= 0.6:
                    continue  # 40% chance we're just not interested

                current_highest = slot['current_bid']
                duration = slot['duration']
                remaining_time = slot['remaining']

                if remaining_time <= 0.1 * duration:
                    new_bid = current_highest * (1 + random.uniform(0, 0.2))
                    print("[AUTO-BID] FINAL STAGE (+20%)")
                else:
                    new_bid = current_highest * (1 + random.uniform(0, 0.1))

                new_bid = round(new_bid, 2)
                print(f"[AUTO-BID] Slot {slot['slot_id']}: Bidding {new_bid} on {slot['object_id']} "
                      f"(current: {current_highest}, remaining: {remaining_time:.1f}s)")

                bid_response = send_to_server(f"{messages.PLACE_BID} {token} {new_bid} {slot['slot_id']}")
                print(f"[AUTO-BID] Server response: {bid_response}")
                if bid_response.startswith("BID_ACCEPTED"):
                    log_event(f"Auto-bid {new_bid} on {slot['object_id']}")

        except Exception as e:
            print(f"[AUTO-BID ERROR] {e}")


# ==================== WEB DASHBOARD ====================

app = Flask(__name__)


@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/state')
def api_state():
    if logged_in:
        refresh_profile()
        auctions = fetch_auction_slots()
    else:
        auctions = [{'slot_id': 0, 'active': False}, {'slot_id': 1, 'active': False}]

    with activity_log_lock:
        events = list(activity_log)[-100:][::-1]

    return jsonify({
        'logged_in': logged_in,
        'username': username,
        'token': token,
        'peer_port': peer_port,
        'profile': profile,
        'auctions': auctions,
        'items': list_items(),
        'events': events,
    })


@app.route('/api/register', methods=['POST'])
def api_register():
    data = request.get_json(force=True)
    resp = send_to_server(f"{messages.REGISTER} {data.get('username', '')} {data.get('password', '')}")
    log_event(f"Register attempt: {resp}")
    return jsonify({'ok': resp.startswith('SUCCESS'), 'message': resp})


@app.route('/api/login', methods=['POST'])
def api_login():
    global token, logged_in, username, bid_thread_started
    data = request.get_json(force=True)
    resp = send_to_server(
        f"{messages.LOGIN} {data.get('username', '')} {data.get('password', '')} {peer_port}"
    )

    if resp.startswith('SUCCESS'):
        token = resp.split()[1]
        logged_in = True
        username = data.get('username', '')
        log_event(f"Logged in as {username}")

        load_and_send_items()
        refresh_profile()

        threading.Thread(target=auto_generate_objects, daemon=True).start()
        if not bid_thread_started:
            threading.Thread(target=auto_bid_loop, daemon=True).start()
            bid_thread_started = True

        return jsonify({'ok': True, 'message': resp})

    return jsonify({'ok': False, 'message': resp})


@app.route('/api/logout', methods=['POST'])
def api_logout():
    global token, logged_in, username
    if not token:
        return jsonify({'ok': False, 'message': 'Not logged in'})

    resp = send_to_server(f"{messages.LOGOUT} {token}")
    if resp.startswith('SUCCESS'):
        log_event(f"{username} logged out")
        token = None
        logged_in = False
        username = None

    return jsonify({'ok': resp.startswith('SUCCESS'), 'message': resp})


@app.route('/api/bid', methods=['POST'])
def api_bid():
    if not token:
        return jsonify({'ok': False, 'message': 'Not logged in'}), 400

    data = request.get_json(force=True)
    slot_id = int(data.get('slot_id', 0))
    amount = float(data.get('amount', 0))

    resp = send_to_server(f"{messages.PLACE_BID} {token} {amount} {slot_id}")
    log_event(f"Bid {amount} on slot {slot_id}: {resp}")
    return jsonify({'ok': resp.startswith('BID_ACCEPTED'), 'message': resp})


@app.route('/api/sell', methods=['POST'])
def api_sell():
    if not token:
        return jsonify({'ok': False, 'message': 'Not logged in'}), 400

    data = request.get_json(force=True)
    description = data.get('description', 'Item')
    start_bid = int(data.get('start_bid', 10))
    auction_duration = int(data.get('auction_duration', 60))

    object_id = create_item_file(description, start_bid, auction_duration)
    metadata = (
        f"object_id: {object_id}; description: {description}; "
        f"start_bid: {start_bid}; auction_duration: {auction_duration}"
    )
    resp = send_to_server(f"{messages.REQUEST_AUCTION} {token} {metadata}")
    log_event(f"Listed {object_id} ({description}, start bid {start_bid})")
    return jsonify({'ok': resp == 'ITEM_RECEIVED', 'message': resp, 'object_id': object_id})


# ==================== MAIN ====================

if __name__ == "__main__":
    peer_port = int(input("Enter peer port (e.g. 6000, 6001): "))
    web_port = peer_port + 3000

    SHARED_DIR = os.path.join(REPO_ROOT, "data", f"peer_{peer_port}", "shared_directory")
    os.makedirs(SHARED_DIR, exist_ok=True)
    _init_object_counter()

    threading.Thread(target=start_peer_server, args=(peer_port,), daemon=True).start()
    threading.Thread(target=start_udp_confirm_listener, args=(peer_port,), daemon=True).start()

    time.sleep(0.5)
    print(f"\n[READY] Peer running on port {peer_port}")
    print(f"[READY] GBN UDP receive port: {peer_port + 1000}")
    print(f"[READY] UDP confirm port: {peer_port + 2000}")
    print(f"[READY] Dashboard: http://127.0.0.1:{web_port}")

    try:
        app.run(host='127.0.0.1', port=web_port, threaded=True, use_reloader=False)
    except KeyboardInterrupt:
        print("\nShutting down...")
    finally:
        running = False
        if token:
            try:
                send_to_server(f"{messages.LOGOUT} {token}")
            except Exception:
                pass
        client.close()
