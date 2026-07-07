import socket
import threading
import random
import time
from collections import deque
from datetime import datetime
from threading import Event, Lock

from flask import Flask, jsonify, render_template

import messages

# ==================== DATA STRUCTURES ====================

# Registered users: username -> {password, num_auctions_seller, num_auctions_bidder, reputation_score}
users = {}

# Active (logged in) users: token_id -> {username, ip, port, conn}
active_users = {}

# Auction queue (FCFS candidates): list of dicts {token_id, object_id, description, start_bid, auction_duration}
auction_queue = []

# ==================== 2 CONCURRENT AUCTION SLOTS ====================
# The server runs 2 independent auction slots (0 and 1) at once, each with its own
# item, bidding state and lock, instead of a single global auction.

AUCTIONS = 2  # number of concurrent auction slots

auctions = {
    0: {
        'active': False,
        'item': None,
        'current_bid': 0.0,
        'highest_bidder': None,
        'second_bidder': None,        # runner-up bidder, used as fallback if the winner cancels
        'second_bid': 0.0,
        'bid_history': [],            # [(token, bid), ...] full bid history for this run of the slot
        'start_time': 0,
        'duration': 0,
        'seller_token': None,
        'cancelled': Event(),
        'bidders': set()
    },
    1: {
        'active': False,
        'item': None,
        'current_bid': 0.0,
        'highest_bidder': None,
        'second_bidder': None,
        'second_bid': 0.0,
        'bid_history': [],
        'start_time': 0,
        'duration': 0,
        'seller_token': None,
        'cancelled': Event(),
        'bidders': set()
    }
}

# Locks for thread safety
users_lock = Lock()
active_users_lock = Lock()
queue_lock = Lock()
auction_locks = {0: Lock(), 1: Lock()}
bid_locks = {0: Lock(), 1: Lock()}

# Purchase confirmation flags: key (object_id, buyer_token) -> True/False/None (pending)
purchase_confirmations = {}
purchase_confirmations_lock = Lock()

# Object ownership tracking: object_id -> username of current owner
object_ownership = {}
ownership_lock = Lock()

# Rolling activity log, shown live on the admin dashboard
activity_log = deque(maxlen=300)
activity_log_lock = Lock()

BETA = 0.25  # reputation update weight

# ==================== SERVER SETTINGS ====================

HOST = '127.0.0.1'
PORT = 5000
ADMIN_PORT = 5050  # web dashboard port

server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind((HOST, PORT))
server.listen()

print("=" * 50)
print("       AUCTION SERVER STARTED")
print(f"       Listening on {HOST}:{PORT}")
print(f"       Admin dashboard on http://{HOST}:{ADMIN_PORT}")
print("=" * 50)


# ==================== HELPERS ====================

def log_event(message):
    """Append a timestamped line to the in-memory activity log used by the admin dashboard."""
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {message}"
    with activity_log_lock:
        activity_log.append(line)


def notify_peer(token, message):
    """Send a notification message to a peer through its peer server socket.
    Used for AUCTION_WON, AUCTION_SOLD, BID_UPDATE, etc.
    """
    with active_users_lock:
        if token not in active_users:
            return False
        ip = active_users[token]['ip']
        port = active_users[token]['port']

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(5)
        s.connect((ip, port))
        s.sendall(message.encode())
        s.close()
        return True
    except Exception as e:
        print(f"[NOTIFY ERROR] Could not reach peer {token}: {e}")
        return False


def check_seller_active(token):
    """checkActive: verifies whether the seller is still online."""
    with active_users_lock:
        if token not in active_users:
            return False
        ip = active_users[token]['ip']
        port = active_users[token]['port']

    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(3)
        s.connect((ip, port))
        s.sendall(messages.CHECK_ACTIVE.encode())
        response = s.recv(1024).decode()
        s.close()
        return response == "ACTIVE"
    except Exception:
        return False


def notify_all_bidders_slot(slot_id, message):
    """Notify every bidder registered on a given auction slot."""
    with auction_locks[slot_id]:
        bidders = list(auctions[slot_id]['bidders'])
    for token in bidders:
        notify_peer(token, message)


# ==================== REPUTATION SCORE ====================
# new_score = (1 - BETA) * old_score + BETA * {0 or 1}

def update_reputation(username, success):
    """Update a user's reputation_score after a transaction succeeds or fails/cancels."""
    outcome = 1 if success else 0
    with users_lock:
        if username in users:
            old_score = users[username]['reputation_score']
            new_score = (1 - BETA) * old_score + BETA * outcome
            users[username]['reputation_score'] = new_score
            print(f"[REPUTATION] {username}: {old_score:.3f} -> {new_score:.3f} "
                  f"({'SUCCESS' if success else 'FAILURE'})")
            log_event(f"Reputation {username}: {old_score:.3f} -> {new_score:.3f} "
                      f"({'success' if success else 'failure'})")


# ==================== QUEUE SELECTION BASED ON REPUTATION ====================

def pick_from_queue():
    """
    Picks the next item from the auction queue.
    Compares the reputation_score of the 1st item's owner against the 2nd's:
    if the 1st has a lower reputation, the 2nd item is picked instead. Otherwise FCFS.
    Reputation is read outside queue_lock to avoid nested locking.
    """
    with queue_lock:
        if len(auction_queue) == 0:
            return None
        if len(auction_queue) == 1:
            return auction_queue.pop(0)
        token_1st = auction_queue[0]['token_id']
        token_2nd = auction_queue[1]['token_id']

    rep_1st = 1.0
    rep_2nd = 1.0

    with active_users_lock:
        username_1st = active_users.get(token_1st, {}).get('username', '')
        username_2nd = active_users.get(token_2nd, {}).get('username', '')

    with users_lock:
        if username_1st in users:
            rep_1st = users[username_1st]['reputation_score']
        if username_2nd in users:
            rep_2nd = users[username_2nd]['reputation_score']

    with queue_lock:
        # Re-check length: it may have changed while the lock was released above.
        if len(auction_queue) == 0:
            return None
        if len(auction_queue) == 1:
            return auction_queue.pop(0)
        if rep_1st < rep_2nd:
            print(f"[QUEUE] Skipping 1st item (rep={rep_1st:.3f}) -> picking 2nd (rep={rep_2nd:.3f})")
            return auction_queue.pop(1)
        else:
            return auction_queue.pop(0)


# ==================== CLIENT HANDLING ====================

def handle_client(conn, addr):
    """
    Handles a single peer connection on its own thread.
    Supports: REGISTER, LOGIN, LOGOUT, REQUEST_AUCTION, GET_CURRENT, GET_DETAILS,
    PLACE_BID, GET_PROFILE, NOTIFY_SERVER_PURCHASE.
    """
    print(f"[NEW CONNECTION] {addr}")

    while True:
        try:
            data = conn.recv(4096)
            if not data:
                break

            message = data.decode()
            print(f"[{addr}] {message}")

            parts = message.split()
            command = parts[0]

            # ---------------- REGISTER ----------------
            if command == messages.REGISTER:
                username = parts[1]
                password = parts[2]

                with users_lock:
                    if username in users:
                        conn.sendall(b"FAIL Username already exists")
                    else:
                        users[username] = {
                            'password': password,
                            'num_auctions_seller': 0,
                            'num_auctions_bidder': 0,
                            'reputation_score': 1.0
                        }
                        conn.sendall(b"SUCCESS")
                        print(f"[REGISTER] User '{username}' registered (reputation=1.0)")
                        log_event(f"{username} registered")

            # ---------------- LOGIN ----------------
            elif command == messages.LOGIN:
                username = parts[1]
                password = parts[2]
                peer_port = int(parts[3])

                with users_lock:
                    if username not in users or users[username]['password'] != password:
                        conn.sendall(b"FAIL Invalid credentials")
                        continue

                with active_users_lock:
                    while True:
                        token = str(random.randint(10000, 99999))
                        if token not in active_users:
                            break

                    active_users[token] = {
                        'username': username,
                        'ip': addr[0],
                        'port': peer_port,
                        'conn': conn
                    }

                conn.sendall(f"SUCCESS {token}".encode())
                print(f"[LOGIN] User '{username}' logged in with token {token}, peer port {peer_port}")
                log_event(f"{username} logged in")

            # ---------------- LOGOUT ----------------
            elif command == messages.LOGOUT:
                token = parts[1]

                with active_users_lock:
                    if token not in active_users:
                        conn.sendall(b"FAIL Invalid token")
                        continue

                    username = active_users[token]['username']
                    del active_users[token]

                with queue_lock:
                    auction_queue[:] = [
                        item for item in auction_queue
                        if item['seller_token'] != token
                    ]

                # If the departing user is selling in either slot, cancel that auction.
                for slot_id in range(AUCTIONS):
                    if auctions[slot_id]['active'] and token == auctions[slot_id]['seller_token']:
                        auctions[slot_id]['cancelled'].set()

                conn.sendall(b"SUCCESS")
                print(f"[LOGOUT] User '{username}' (token {token}) logged out")
                log_event(f"{username} logged out")

            # ---------------- REQUEST_AUCTION (getAuctionRequest) ----------------
            elif command == messages.REQUEST_AUCTION:
                seller_token = parts[1]
                item_data = " ".join(parts[2:])

                fields = {}
                for pair in item_data.split(";"):
                    pair = pair.strip()
                    if ":" in pair:
                        key, value = pair.split(":", 1)
                        fields[key.strip()] = value.strip()

                item_entry = {
                    'token_id': seller_token,
                    'object_id': fields.get('object_id', 'unknown'),
                    'description': fields.get('description', 'no description'),
                    'start_bid': float(fields.get('start_bid', '0')),
                    'auction_duration': int(fields.get('auction_duration', '60'))
                }

                with queue_lock:
                    auction_queue.append(item_entry)

                print(f"[AUCTION REQUEST] Item '{item_entry['object_id']}' from token {seller_token} added to queue")
                log_event(f"Item {item_entry['object_id']} queued for auction")
                conn.sendall(b"ITEM_RECEIVED")

            # ---------------- GET_CURRENT (sendCurrentAuction) ----------------
            elif command == messages.GET_CURRENT:
                responses = []
                for slot_id in range(AUCTIONS):
                    with auction_locks[slot_id]:
                        if auctions[slot_id]['active'] and auctions[slot_id]['item']:
                            item = auctions[slot_id]['item']
                            responses.append(
                                f"AUCTION_{slot_id} {item['object_id']} {item['description']}"
                            )
                        else:
                            responses.append(f"NO_AUCTION_{slot_id}")
                conn.sendall(" | ".join(responses).encode())

            # ---------------- GET_DETAILS (sendAuctionDetails) ----------------
            elif command == messages.GET_DETAILS:
                if len(parts) < 2:
                    print("[WARNING] No slot_id provided, defaulting to 0")
                    slot_id = 0
                else:
                    slot_id = int(parts[1])

                if slot_id not in auctions:
                    conn.sendall(b"INVALID_SLOT")
                    continue

                with auction_locks[slot_id]:
                    if auctions[slot_id]['active'] and auctions[slot_id]['item']:
                        with bid_locks[slot_id]:
                            elapsed = time.time() - auctions[slot_id]['start_time']
                            remaining = max(0, auctions[slot_id]['duration'] - elapsed)

                            item = auctions[slot_id]['item']

                            response = (
                                f"DETAILS {item['object_id']} "
                                f"{auctions[slot_id]['seller_token']} "
                                f"{auctions[slot_id]['current_bid']} "
                                f"{remaining:.1f} "
                                f"{auctions[slot_id]['duration']}"
                            )
                    else:
                        response = "NO_AUCTION"

                conn.sendall(response.encode())

            # ---------------- PLACE_BID ----------------
            elif command == messages.PLACE_BID:
                token = parts[1]
                bid = float(parts[2])
                slot_id = int(parts[3]) if len(parts) > 3 else 0

                if slot_id not in auctions:
                    conn.sendall(b"INVALID_SLOT")
                    continue

                with active_users_lock:
                    if token not in active_users:
                        conn.sendall(b"INVALID_TOKEN")
                        continue

                with auction_locks[slot_id]:
                    if not auctions[slot_id]['active']:
                        conn.sendall(b"NO_ACTIVE_AUCTION")
                        continue

                    if token == auctions[slot_id]['seller_token']:
                        conn.sendall(b"CANNOT_BID_OWN_ITEM")
                        continue

                with bid_locks[slot_id]:
                    auc = auctions[slot_id]
                    if bid <= auc['current_bid']:
                        conn.sendall(b"BID_TOO_LOW")
                    elif bid < auc['item']['start_bid']:
                        conn.sendall(b"BID_BELOW_START")
                    else:
                        # The previous highest bidder becomes the runner-up (fallback candidate).
                        if auc['highest_bidder'] is not None and auc['highest_bidder'] != token:
                            auc['second_bidder'] = auc['highest_bidder']
                            auc['second_bid'] = auc['current_bid']

                        auc['current_bid'] = bid
                        auc['highest_bidder'] = token

                        auc['bid_history'].append((token, bid))
                        auc['bidders'].add(token)

                        with active_users_lock:
                            bidder_name = active_users.get(token, {}).get('username', 'Unknown')

                        print(f"[BID] Slot {slot_id}: {bidder_name} bid {bid} on {auc['item']['object_id']}")
                        log_event(f"{bidder_name} bid {bid} on {auc['item']['object_id']} (slot {slot_id})")
                        conn.sendall(f"BID_ACCEPTED {auc['current_bid']}".encode())

                        bid_update_msg = (
                            f"{messages.BID_UPDATE} {auc['item']['object_id']} "
                            f"{auc['current_bid']} {bidder_name}"
                        )
                        threading.Thread(
                            target=notify_all_bidders_slot,
                            args=(slot_id, bid_update_msg),
                            daemon=True
                        ).start()

            # ---------------- GET_PROFILE ----------------
            elif command == messages.GET_PROFILE:
                token = parts[1]

                with active_users_lock:
                    username = active_users.get(token, {}).get('username')

                if not username:
                    conn.sendall(b"FAIL Invalid token")
                    continue

                with users_lock:
                    user = users.get(username)
                    if not user:
                        conn.sendall(b"FAIL Unknown user")
                        continue
                    response = (
                        f"PROFILE {username} {user['reputation_score']:.3f} "
                        f"{user['num_auctions_seller']} {user['num_auctions_bidder']}"
                    )

                conn.sendall(response.encode())

            # ---------------- NOTIFY_SERVER_PURCHASE ----------------
            elif command == messages.NOTIFY_SERVER_PURCHASE:
                notifier_token = parts[1]
                object_id = parts[2]
                status = parts[3] if len(parts) > 3 else ''

                with active_users_lock:
                    notifier_name = active_users.get(notifier_token, {}).get('username', 'Unknown')

                if status == 'seller_done':
                    print(f"[SELLER DONE] Seller '{notifier_name}' completed transfer of {object_id}")
                    log_event(f"{notifier_name} finished sending {object_id}")
                    conn.sendall(b"PURCHASE_NOTED")
                    continue

                if not status:
                    print("[WARN] NOTIFY_SERVER_PURCHASE missing status flag")
                    conn.sendall(b"PURCHASE_NOTED")
                    continue

                success = status.lower() == 'true'

                if success:
                    print(f"[PURCHASE CONFIRMED] Buyer '{notifier_name}' confirmed purchase of {object_id}")
                    log_event(f"{notifier_name} confirmed purchase of {object_id}")
                    with ownership_lock:
                        object_ownership[object_id] = notifier_name
                        print(f"[OWNERSHIP] {object_id} now owned by '{notifier_name}'")
                else:
                    print(f"[PURCHASE CANCELLED] Buyer '{notifier_name}' cancelled purchase of {object_id}")
                    log_event(f"{notifier_name} cancelled purchase of {object_id}")

                confirm_key = (object_id, notifier_token)
                with purchase_confirmations_lock:
                    if confirm_key in purchase_confirmations:
                        purchase_confirmations[confirm_key] = success

                conn.sendall(b"PURCHASE_NOTED")

            else:
                conn.sendall(b"UNKNOWN_COMMAND")

        except Exception as e:
            print(f"[ERROR] {addr}: {e}")
            break

    # Handle disconnect
    with active_users_lock:
        disconnected_token = None
        for token, info in active_users.items():
            if info['conn'] == conn:
                disconnected_token = token
                break

        if disconnected_token:
            username = active_users[disconnected_token]['username']
            del active_users[disconnected_token]
            print(f"[DISCONNECTED] User '{username}' (token {disconnected_token}) disconnected")
            log_event(f"{username} disconnected")

            for slot_id in range(AUCTIONS):
                if auctions[slot_id]['active'] and disconnected_token == auctions[slot_id]['seller_token']:
                    auctions[slot_id]['cancelled'].set()

    conn.close()
    print(f"[CONNECTION CLOSED] {addr}")


# ==================== AUCTION ENGINE (startAuction) ====================

def run_auction_slot(slot_id):
    """
    Independent worker loop for one auction slot. Two of these run concurrently
    (one per slot), each pulling items from the shared queue via pick_from_queue()
    and managing runner-up fallback if the winner cancels.
    """
    while True:
        item = None
        while item is None:
            item = pick_from_queue()
            if item is None:
                time.sleep(2)

        auc = auctions[slot_id]
        with auction_locks[slot_id]:
            auc['item'] = item
            auc['seller_token'] = item['token_id']
            auc['active'] = True
            auc['cancelled'].clear()
            auc['bidders'] = set()
            auc['bid_history'] = []
            auc['second_bidder'] = None
            auc['second_bid'] = 0.0
            auc['duration'] = item['auction_duration']
            auc['start_time'] = time.time()

        with bid_locks[slot_id]:
            auc['current_bid'] = item['start_bid']
            auc['highest_bidder'] = None

        with active_users_lock:
            seller_name = active_users.get(auc['seller_token'], {}).get('username', 'Unknown')
        with users_lock:
            if seller_name in users:
                users[seller_name]['num_auctions_seller'] += 1

        print(f"\n{'=' * 50}")
        print(f">>> NEW AUCTION STARTED (Slot {slot_id}) <<<")
        print(f"  Object: {item['object_id']}")
        print(f"  Description: {item['description']}")
        print(f"  Start Bid: {item['start_bid']}")
        print(f"  Duration: {item['auction_duration']}s")
        print(f"  Seller: {seller_name} (token {auc['seller_token']})")
        print(f"{'=' * 50}")
        log_event(f"Auction started (slot {slot_id}): {item['object_id']} by {seller_name}, "
                  f"start bid {item['start_bid']}")

        # Auction timer
        while time.time() - auc['start_time'] < auc['duration']:
            if auc['cancelled'].is_set():
                break

            elapsed_check = int(time.time() - auc['start_time'])
            if elapsed_check % 5 == 0:
                if not check_seller_active(auc['seller_token']):
                    with active_users_lock:
                        if auc['seller_token'] not in active_users:
                            auc['cancelled'].set()
                            break

            time.sleep(1)

        # ---- Auction cancelled (seller disconnected) ----
        if auc['cancelled'].is_set():
            print(f"\n{'=' * 50}")
            print(f">>> AUCTION CANCELLED (Slot {slot_id}) <<<")
            print(f"  Reason: Seller disconnected")
            print(f"  Object: {item['object_id']}")
            print(f"{'=' * 50}")
            log_event(f"Auction cancelled (slot {slot_id}): {item['object_id']} (seller disconnected)")

            cancel_msg = f"{messages.AUCTION_CANCELLED} {item['object_id']}"
            threading.Thread(
                target=notify_all_bidders_slot,
                args=(slot_id, cancel_msg),
                daemon=True
            ).start()

            with auction_locks[slot_id]:
                auc['active'] = False
                auc['item'] = None
            continue

        # ---- Normal auction end ----
        print(f"\n{'=' * 50}")
        print(f">>> AUCTION ENDED (Slot {slot_id}) <<<")
        print(f"  Object: {item['object_id']}")

        with bid_locks[slot_id]:
            final_bid = auc['current_bid']
            winner_token = auc['highest_bidder']
            fallback_token = auc['second_bidder']
            fallback_bid = auc['second_bid']

        if winner_token is not None:
            with active_users_lock:
                winner_name = active_users.get(winner_token, {}).get('username', 'Unknown')
                seller_ip = active_users.get(auc['seller_token'], {}).get('ip', '')
                seller_port = active_users.get(auc['seller_token'], {}).get('port', 0)

            print(f"  Winner: {winner_name} (token {winner_token})")
            print(f"  Winning Bid: {final_bid}")
            print(f"{'=' * 50}")
            log_event(f"Auction ended (slot {slot_id}): {item['object_id']} won by {winner_name} at {final_bid}")

            win_msg = (
                f"{messages.AUCTION_WON} {item['object_id']} {final_bid} "
                f"{seller_ip} {seller_port} {slot_id}"
            )
            notify_peer(winner_token, win_msg)

            sold_msg = (
                f"{messages.AUCTION_SOLD} {item['object_id']} {final_bid} {winner_name}"
            )
            notify_peer(auc['seller_token'], sold_msg)

            # Wait for purchase confirmation, falling back to the next bidder if needed.
            bid_history_snapshot = list(auc['bid_history'])
            threading.Thread(
                target=handle_post_auction,
                args=(slot_id, item, winner_token, winner_name, final_bid,
                      fallback_token, fallback_bid, bid_history_snapshot,
                      seller_ip, seller_port, seller_name),
                daemon=True
            ).start()

        else:
            print("  No valid bids received")
            print(f"{'=' * 50}")
            log_event(f"Auction ended (slot {slot_id}): {item['object_id']} had no bids")

            no_bid_msg = f"{messages.AUCTION_ENDED_NO_BIDS} {item['object_id']}"
            notify_peer(auc['seller_token'], no_bid_msg)

        with auction_locks[slot_id]:
            auc['active'] = False
            auc['item'] = None


# ==================== POST-AUCTION HANDLING (FALLBACK) ====================


def handle_post_auction(slot_id, item, winner_token, winner_name, final_bid,
                        fallback_token, fallback_bid, bid_history,
                        seller_ip, seller_port, seller_name):
    """
    Runs after an auction ends with a winner.
    - Waits for NOTIFY_SERVER_PURCHASE (max 120s).
    - Success: raises the buyer's reputation and num_auctions_bidder.
    - Cancel/timeout: lowers reputation, falls back to the runner-up, then to the
      next highest bidder in bid_history if that one also fails.
    """
    def try_offer_to(candidate_token, candidate_bid):
        """Offers the item to a fallback candidate and waits for their confirmation."""
        candidate_name = ''
        with active_users_lock:
            if candidate_token not in active_users:
                return False
            candidate_name = active_users[candidate_token].get('username', 'Unknown')
            seller_token_now = next(
                (t for t, info in active_users.items()
                 if info.get('ip') == seller_ip and info.get('port') == seller_port),
                None
            )

        print(f"[FALLBACK] Offering {item['object_id']} to {candidate_name} at {candidate_bid}")
        log_event(f"Offering {item['object_id']} to {candidate_name} at {candidate_bid} (fallback)")
        win_msg = (
            f"{messages.AUCTION_WON} {item['object_id']} {candidate_bid} "
            f"{seller_ip} {seller_port} {slot_id}"
        )
        notify_peer(candidate_token, win_msg)

        if seller_token_now:
            sold_msg = (
                f"{messages.AUCTION_SOLD} {item['object_id']} {candidate_bid} {candidate_name}"
            )
            notify_peer(seller_token_now, sold_msg)

        c_key = (item['object_id'], candidate_token)
        with purchase_confirmations_lock:
            purchase_confirmations[c_key] = None

        c_timeout = 120
        c_elapsed = 0
        c_confirmed = None
        while c_elapsed < c_timeout:
            time.sleep(1)
            c_elapsed += 1
            with purchase_confirmations_lock:
                c_confirmed = purchase_confirmations.get(c_key)
            if c_confirmed is not None:
                break

        with purchase_confirmations_lock:
            purchase_confirmations.pop(c_key, None)

        if c_confirmed is True:
            update_reputation(candidate_name, success=True)
            with users_lock:
                if candidate_name in users:
                    users[candidate_name]['num_auctions_bidder'] += 1
            print(f"[FALLBACK] Purchase confirmed by {candidate_name}.")
            return True
        else:
            update_reputation(candidate_name, success=False)
            print(f"[FALLBACK] {candidate_name} cancelled/timeout.")
            return False

    # -------- Wait for the original winner --------
    confirm_key = (item['object_id'], winner_token)
    with purchase_confirmations_lock:
        purchase_confirmations[confirm_key] = None

    timeout = 120
    elapsed = 0
    confirmed = None

    while elapsed < timeout:
        time.sleep(1)
        elapsed += 1
        with purchase_confirmations_lock:
            confirmed = purchase_confirmations.get(confirm_key)
        if confirmed is not None:
            break

    with purchase_confirmations_lock:
        purchase_confirmations.pop(confirm_key, None)

    if confirmed is True:
        update_reputation(winner_name, success=True)
        with users_lock:
            if winner_name in users:
                users[winner_name]['num_auctions_bidder'] += 1
        print(f"[POST-AUCTION] Purchase of {item['object_id']} confirmed by {winner_name}.")
        return

    # -------- Cancel / timeout -> lower winner's reputation --------
    if confirmed is False:
        print(f"[POST-AUCTION] {winner_name} cancelled purchase of {item['object_id']}.")
    else:
        print(f"[POST-AUCTION] Timeout: {winner_name} did not confirm {item['object_id']}.")
    update_reputation(winner_name, success=False)

    # -------- Fallback: runner-up, then next highest bids in bid_history --------
    candidates = []
    if fallback_token and fallback_token != winner_token:
        candidates.append((fallback_token, fallback_bid))

    seen = {winner_token, fallback_token}
    for t, b in sorted(bid_history, key=lambda x: x[1], reverse=True):
        if t not in seen:
            candidates.append((t, b))
            seen.add(t)

    for candidate_token, candidate_bid in candidates:
        with active_users_lock:
            is_online = candidate_token in active_users
        if not is_online:
            print(f"[FALLBACK] Candidate {candidate_token} is offline, trying next.")
            continue
        success = try_offer_to(candidate_token, candidate_bid)
        if success:
            return

    print(f"[FALLBACK] No buyer found for {item['object_id']}. Auction closed.")
    log_event(f"No buyer found for {item['object_id']}, auction closed with no sale")


# ==================== ADMIN DASHBOARD (read-only web UI) ====================

admin_app = Flask(__name__)


@admin_app.route('/')
def admin_index():
    return render_template('index.html')


@admin_app.route('/api/state')
def admin_state():
    slots = []
    for slot_id in range(AUCTIONS):
        with auction_locks[slot_id]:
            auc = auctions[slot_id]
            if auc['active'] and auc['item']:
                with bid_locks[slot_id]:
                    elapsed = time.time() - auc['start_time']
                    remaining = max(0, auc['duration'] - elapsed)
                    with active_users_lock:
                        highest_name = active_users.get(auc['highest_bidder'], {}).get('username')
                        seller_name = active_users.get(auc['seller_token'], {}).get('username', 'Unknown')
                    slots.append({
                        'slot_id': slot_id,
                        'active': True,
                        'object_id': auc['item']['object_id'],
                        'description': auc['item']['description'],
                        'current_bid': auc['current_bid'],
                        'highest_bidder': highest_name,
                        'remaining': round(remaining, 1),
                        'duration': auc['duration'],
                        'seller': seller_name,
                        'num_bidders': len(auc['bidders']),
                    })
            else:
                slots.append({'slot_id': slot_id, 'active': False})

    with queue_lock:
        queue_snapshot = list(auction_queue)
    with active_users_lock:
        queue = [{
            'object_id': q['object_id'],
            'description': q['description'],
            'start_bid': q['start_bid'],
            'seller': active_users.get(q['token_id'], {}).get('username', 'offline'),
        } for q in queue_snapshot]

        online_usernames = {info['username'] for info in active_users.values()}

    with users_lock:
        user_rows = [{
            'username': username,
            'reputation_score': round(u['reputation_score'], 3),
            'num_auctions_seller': u['num_auctions_seller'],
            'num_auctions_bidder': u['num_auctions_bidder'],
            'online': username in online_usernames,
        } for username, u in users.items()]

    user_rows.sort(key=lambda u: (-u['online'], u['username']))

    with activity_log_lock:
        log_snapshot = list(activity_log)[-100:][::-1]

    return jsonify({
        'slots': slots,
        'queue': queue,
        'users': user_rows,
        'log': log_snapshot,
    })


# ==================== SERVER STARTUP ====================

for slot in range(AUCTIONS):
    auction_thread = threading.Thread(target=run_auction_slot, args=(slot,), daemon=True)
    auction_thread.start()
    print(f"[SERVER] Auction engine slot {slot} started")

admin_thread = threading.Thread(
    target=lambda: admin_app.run(host=HOST, port=ADMIN_PORT, threaded=True, use_reloader=False),
    daemon=True
)
admin_thread.start()
print(f"[SERVER] Admin dashboard started on http://{HOST}:{ADMIN_PORT}")

print("[SERVER] Waiting for connections...\n")

# Accept incoming peer connections
while True:
    conn, addr = server.accept()
    thread = threading.Thread(target=handle_client, args=(conn, addr), daemon=True)
    thread.start()
