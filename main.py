import asyncio
import json
import random
from collections import defaultdict

from fastapi import FastAPI, WebSocket, WebSocketDisconnect

app = FastAPI()

# ---------------------------------------------------------------------------
# Connection Manager
# ---------------------------------------------------------------------------

class ConnectionManager:
    def __init__(self):
        # token -> set of WebSocket connections subscribed to it
        self.subscriptions: dict[str, set[WebSocket]] = defaultdict(set)
        # websocket -> set of tokens it is subscribed to (for cleanup)
        self.client_tokens: dict[WebSocket, set[str]] = defaultdict(set)

    def subscribe(self, websocket: WebSocket, token: str):
        self.subscriptions[token].add(websocket)
        self.client_tokens[websocket].add(token)

    def disconnect(self, websocket: WebSocket):
        """Remove a client from all its subscriptions."""
        for token in self.client_tokens.pop(websocket, []):
            self.subscriptions[token].discard(websocket)
            if not self.subscriptions[token]:
                del self.subscriptions[token]

    async def broadcast(self, token: str, data: dict):
        dead: list[WebSocket] = []
        for ws in list(self.subscriptions.get(token, [])):
            try:
                await ws.send_json(data)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.disconnect(ws)


manager = ConnectionManager()


# ---------------------------------------------------------------------------
# Market Data Simulator
# ---------------------------------------------------------------------------

class MarketSimulator:
    """Holds session state per token and generates ticks."""

    def __init__(self, token: str):
        self.token = token
        base = round(random.uniform(100, 5000), 2)
        self.open = base
        self.close = round(base * random.uniform(0.98, 1.02), 2)
        self.ltp = base
        self.high = base
        self.low = base

    def tick(self) -> dict:
        # Fluctuate LTP by up to ±0.5 %
        change_pct = random.uniform(-0.005, 0.005)
        self.ltp = round(self.ltp * (1 + change_pct), 2)

        # Update intra-day High / Low
        if self.ltp > self.high:
            self.high = self.ltp
        if self.ltp < self.low:
            self.low = self.ltp

        price_change = round(self.ltp - self.close, 2)
        pct_change = round((price_change / self.close) * 100, 2)
        ltq = random.randint(1, 500)

        return {
            "token": self.token,
            "LTP": self.ltp,
            "Change": price_change,
            "percentageChange": pct_change,
            "LTQ": ltq,
            "High": self.high,
            "Low": self.low,
            "Open": self.open,
            "Close": self.close,
        }


# token -> simulator instance (shared across connections)
simulators: dict[str, MarketSimulator] = {}
# token -> asyncio background task
streaming_tasks: dict[str, asyncio.Task] = {}


async def stream_token(token: str, interval: float = 1.0):
    """Continuously generate ticks and broadcast to all subscribers."""
    sim = simulators[token]
    try:
        while manager.subscriptions.get(token):
            payload = sim.tick()
            await manager.broadcast(token, payload)
            await asyncio.sleep(interval)
    finally:
        # Cleanup when no subscribers remain
        simulators.pop(token, None)
        streaming_tasks.pop(token, None)


def ensure_stream(token: str):
    """Start a background streaming task for a token if not already running."""
    if token not in simulators:
        simulators[token] = MarketSimulator(token)
    if token not in streaming_tasks or streaming_tasks[token].done():
        task = asyncio.create_task(stream_token(token))
        streaming_tasks[token] = task


# ---------------------------------------------------------------------------
# WebSocket Endpoint
# ---------------------------------------------------------------------------

@app.websocket("/ws/market-data/")
async def market_data_ws(websocket: WebSocket):
    await websocket.accept()
    print(f"[+] Client connected: {websocket.client}")

    try:
        while True:
            raw = await websocket.receive_text()

            try:
                message = json.loads(raw)
            except json.JSONDecodeError:
                await websocket.send_json({"error": "Invalid JSON"})
                continue

            event = message.get("event")
            token = message.get("token")

            if not event or not token:
                await websocket.send_json({"error": "Missing 'event' or 'token'"})
                continue

            if event == "addTicker":
                manager.subscribe(websocket, token)
                ensure_stream(token)
                await websocket.send_json({
                    "event": "subscribed",
                    "token": token,
                    "message": f"Subscribed to {token}"
                })
                print(f"  Subscribed {websocket.client} -> {token}")

            elif event == "removeTicker":
                manager.subscriptions.get(token, set()).discard(websocket)
                manager.client_tokens[websocket].discard(token)
                await websocket.send_json({
                    "event": "unsubscribed",
                    "token": token
                })

            else:
                await websocket.send_json({"error": f"Unknown event: {event}"})

    except WebSocketDisconnect:
        manager.disconnect(websocket)
        print(f"[-] Client disconnected: {websocket.client}")
