# P2P Auction System

A peer-to-peer auction platform built on raw TCP/UDP sockets: a central auction
server coordinates bidding while peers exchange the actual purchased files
directly between each other over a custom Go-Back-N protocol on UDP. Each side
also ships a live web dashboard, so the whole system can be watched and driven
from the browser instead of a terminal.

## Overview

The server runs two auctions at the same time, picks which queued item starts
next based on the seller's reputation, and falls back to the next highest
bidder automatically if a winning bidder cancels. Peers act as both sellers
and bidders: they list items for sale, place bids manually or automatically,
and transfer the sold files to each other with a loss-simulating Go-Back-N
implementation rather than a plain TCP `send`.

## Features

- Two concurrent auction slots, each with its own lock, timer, and bid state
- Reputation score per user (`new = (1 - beta) * old + beta * {0, 1}`), used both
  as a trust signal and to decide which of the two oldest queued items runs next
- Automatic fallback to the second-highest bidder, then the next highest in the
  bid history, if the winner cancels or times out
- File transfer between peers over UDP using Go-Back-N (window of 3, 64 byte
  packets, 2s timeout), with a simulated 20% packet loss and 80% ACK delivery
  rate to exercise retransmission
- A winning bidder accepts the purchase 70% of the time and cancels 30% of the
  time, and cancelling lowers their reputation
- A bid raises the current price by up to 10%, or up to 20% once the auction
  is in its last 10% of remaining time
- Live web dashboard for every peer (login, current auctions, bidding, listing
  new items, activity feed) and a read-only admin dashboard for the server
  (both slots, the pending queue, every user's reputation, and a live log)

## Architecture

```mermaid
flowchart LR
    subgraph PeerA[Peer A process]
        PA[peer.py]
        PAWeb[Dashboard :900x]
    end
    subgraph PeerB[Peer B process]
        PB[peer.py]
        PBWeb[Dashboard :900x]
    end
    subgraph ServerProc[Server process]
        S[auction_server.py]
        SWeb[Admin dashboard :5050]
    end

    PA -- TCP: register/login/bid --> S
    PB -- TCP: register/login/bid --> S
    S -- TCP: AUCTION_WON / AUCTION_SOLD / BID_UPDATE --> PA
    S -- TCP: AUCTION_WON / AUCTION_SOLD / BID_UPDATE --> PB
    PA <-- TCP handshake, then UDP Go-Back-N file transfer --> PB
    PAWeb -.reads state from.-> PA
    PBWeb -.reads state from.-> PB
    SWeb -.reads state from.-> S
```

The auction server never touches the traded files themselves. It only
coordinates who is bidding on what; once an auction ends, the buyer and seller
negotiate the file transfer directly with each other.

## Technologies

- Python 3, standard library `socket`, `threading`, `struct`
- Flask for the two embedded web dashboards
- Vanilla HTML/CSS/JavaScript on the frontend (polling `fetch`, no build step)

## System Design

**Concurrent auction slots.** The server owns two independent slot workers
(slot 0 and slot 1), each with its own lock, timer, and bidding state, so two
items can be auctioned off at once without blocking each other.

**Queue selection.** New items go into a shared FCFS queue. When a slot frees
up, it compares the reputation of the first and second queued sellers; if the
first has a lower reputation, the second item is promoted ahead of it.

**Reputation.** Every user starts at `reputation_score = 1.0`. After each
transaction it updates as `new = (1 - beta) * old + beta * outcome`, with
`beta = 0.25` and `outcome` being 1 for a completed purchase and 0 for a
cancellation or timeout.

**Bid growth.** A new bid must beat the current highest and clear the item's
start price. Its cap grows over time: up to 10% above the current bid normally,
up to 20% once the auction has less than 10% of its total duration left.

**Winner fallback.** Once an auction ends, the winner has 120 seconds to
confirm the purchase. A confirmed win raises their reputation and bidder count.
A cancellation or timeout lowers it and the item is re-offered to the
second-highest bidder, then to the next highest bid in the auction's history,
until someone confirms or the candidates run out.

**File transfer (Go-Back-N over UDP).** The seller chunks the file into 64 byte
packets and sends up to 3 unacknowledged packets at a time. Any packet not
ACKed within 2 seconds triggers a retransmission from the oldest unacknowledged
packet. The receiver simulates an unreliable link: it drops 20% of incoming
packets and only sends an ACK 80% of the time, so retransmissions actually
happen during a normal run.

## Screenshots

Add screenshots of your own run under `docs/screenshots/` and reference them
here, for example:

- Peer dashboard: logged in, two live auction slots with progress bars, your
  own inventory, and the activity feed
- Server admin dashboard: both slots, the registered users table with
  reputation scores, the pending queue, and the live log

```markdown
![Peer dashboard](docs/screenshots/peer-dashboard.png)
![Admin dashboard](docs/screenshots/admin-dashboard.png)
```

## Installation

```bash
git clone <this-repo-url>
cd p2p-auction-system
pip install -r requirements.txt
```

Start the server first:

```bash
python server/auction_server.py
```

Then start one peer per terminal (each asks for a TCP port on startup, e.g.
`6000`, `6001`, ...):

```bash
python peer/peer.py
```

Each process prints the URL of its own dashboard on startup:

- Server admin dashboard: `http://127.0.0.1:5050`
- Peer dashboard: `http://127.0.0.1:<peer_port + 3000>` (e.g. `9000` for port `6000`)

## How It Works

1. A peer registers and logs in through its dashboard, which opens a TCP
   connection to the auction server and starts that peer's own TCP/UDP
   listeners in the background.
2. Listing an item (manually from the dashboard, or automatically at random
   intervals) sends its metadata to the server's queue.
3. The server pulls items from the queue into whichever of its two slots is
   free, applying the reputation-based selection rule.
4. Other peers see the live auction on their dashboard and bid, either by
   clicking "Bid" or through each peer's background auto-bidder, which checks
   both slots once a minute and bids with 60% probability if it doesn't own
   the item.
5. When the timer runs out, the highest bidder is notified. They accept the
   purchase 70% of the time; accepting kicks off the peer-to-peer Go-Back-N
   file transfer, after which both sides tell the server, updating reputation
   and stats.
6. If the winner cancels or never responds, the server offers the item to the
   next highest bidder still online, repeating until someone buys it or the
   candidates run out.

## License

All Rights Reserved. See [LICENSE](LICENSE). This repository is public for
portfolio and evaluation purposes only; it does not grant a license to reuse
the code.
