import asyncio
import logging
import signal
import os
import time
from typing import List
from datetime import datetime
from contextlib import asynccontextmanager
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
import redis.asyncio as redis

# CONFIGURATION
SHUTDOWN_TIMEOUT_SECONDS = 30 * 60
HEARTBEAT_INTERVAL_SECONDS = 10
REDIS_URL = "redis://localhost"
CHANNEL_NAME = "broadcast_channel"

# LOGGING
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] (PID: %(process)d) %(message)s",
    datefmt="%H:%M:%S"
)
logger = logging.getLogger("Server")



redis_client = None


# CONNECTION MANAGER
class ConnectionManager:

    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)
        logger.info(f"Client connected. Local active count: {len(self.active_connections)}")

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
            logger.info(f"Client disconnected. Local active count: {len(self.active_connections)}")

    async def send_to_local_clients(self, message: str):
        if not self.active_connections:
            logger.debug("No local clients to broadcast to.")
            return
            
        logger.info(f"Broadcasting to {len(self.active_connections)} local clients: {message}")
        for connection in self.active_connections:
            try:
                await connection.send_text(message)
            except Exception as e:
                logger.error(f"Error sending message: {e}")

    @property
    def connection_count(self):
        return len(self.active_connections)

manager = ConnectionManager()


# BACKGROUND TASKS

async def redis_subscriber():
    try:
        subscriber = redis_client.pubsub()
        await subscriber.subscribe(CHANNEL_NAME)
        logger.info(f"Subscribed to Redis channel: '{CHANNEL_NAME}'")

        async for message in subscriber.listen():
            if message["type"] == "message":
                data = message["data"].decode("utf-8")
                await manager.send_to_local_clients(data)
    except asyncio.CancelledError:
        logger.info("Redis subscriber task cancelled (Shutdown).")
    except Exception as e:
        logger.error(f"Redis subscriber error: {e}")

async def periodic_heartbeat():
    logger.info(f"Heartbeat task started (Interval: {HEARTBEAT_INTERVAL_SECONDS}s)")
    try:
        while True:
            await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
            
            if manager.connection_count > 0:
                pid = os.getpid()
                timestamp = datetime.now().strftime("%H:%M:%S")
                msg = f"Heartbeat from Worker {pid}: Server Time {timestamp}"
                
                await manager.send_to_local_clients(msg)
    except asyncio.CancelledError:
        logger.info("Heartbeat task cancelled (Shutdown).")


# GRACEFUL SHUTDOWN
shutdown_event = asyncio.Event()

def signal_handler(sig, frame):
    logger.warning(f"SIGNAL {sig} RECEIVED. Initiating Graceful Shutdown Protocol...")
    try:
        loop = asyncio.get_running_loop()
        loop.call_soon_threadsafe(shutdown_event.set)
    except RuntimeError:
        logger.error("Could not find running loop to set shutdown event.")

async def shutdown_monitor(original_sigint, original_sigterm):

    await shutdown_event.wait()

    pid = os.getpid()
    msg = f"System [Worker {pid}]: Shutdown sequence initiated. Please disconnect."
    logger.info(msg)

    if redis_client:
        await redis_client.publish(CHANNEL_NAME, msg)

    start_time = time.time()
    logger.info(f"Waiting for {manager.connection_count} active connections to close...")
    
    while manager.connection_count > 0:
        elapsed = time.time() - start_time
        remaining = SHUTDOWN_TIMEOUT_SECONDS - elapsed
        
        if remaining <= 0:
            msg = f"System [Worker {pid}]: Shutdown timeout ({SHUTDOWN_TIMEOUT_SECONDS}s) reached. Forcing exit."
            logger.error(msg)
            if redis_client: await redis_client.publish(CHANNEL_NAME, msg)
            break

        if int(elapsed) % 2 == 0:
            msg = f"System [Worker {pid}]: Waiting for {manager.connection_count} clients. Server dies in {int(remaining)}s..."
            logger.info(msg)
            if redis_client:
                await redis_client.publish(CHANNEL_NAME, msg)
        
        await asyncio.sleep(1)

    logger.info(f"Worker {pid}: No active connections (or timeout reached). Ready to exit.")

    signal.signal(signal.SIGINT, original_sigint if callable(original_sigint) else signal.SIG_DFL)
    signal.signal(signal.SIGTERM, original_sigterm if callable(original_sigterm) else signal.SIG_DFL)
    
    os.kill(os.getpid(), signal.SIGINT)


# APP LIFESPAN
@asynccontextmanager
async def lifespan(app: FastAPI):

    global redis_client
    logger.info("Server starting up...")
    
    redis_client = redis.from_url(REDIS_URL)
    
    redis_task = asyncio.create_task(redis_subscriber())
    heartbeat_task = asyncio.create_task(periodic_heartbeat())

    original_sigint = signal.getsignal(signal.SIGINT)
    original_sigterm = signal.getsignal(signal.SIGTERM)
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)

    shutdown_monitor_task = asyncio.create_task(shutdown_monitor(original_sigint, original_sigterm))

    yield
    
    logger.info("Server shutting down...")
    
    heartbeat_task.cancel()
    redis_task.cancel()
    
    if redis_client:
        await redis_client.close()
    
    logger.info("Cleanup complete. Bye.")


# APP & ENDPOINTS
app = FastAPI(lifespan=lifespan)
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text()
            await websocket.send_text(f"Server Echo: {data}")
    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as e:
        logger.error(f"WebSocket Error: {e}")
        manager.disconnect(websocket)

@app.post("/notify")
async def send_notification(message: str = "Test Notification"):
    if redis_client:
        full_msg = f"Notification: {message}"
        logger.info(f"Received /notify request. Publishing to Redis: '{message}'")
        await redis_client.publish(CHANNEL_NAME, full_msg)
        return {"status": "published_to_redis", "message": full_msg}
    return {"status": "error", "detail": "Redis not connected"}

@app.post("/admin/shutdown")
async def trigger_shutdown():
    logger.warning("Remote shutdown requested via HTTP API.")
    os.kill(os.getppid(), signal.SIGINT)
    return {"message": "Shutdown signal sent to Uvicorn Master Process."}

@app.get("/")
async def get():
    with open("static/index.html", "r") as f:
        return HTMLResponse(content=f.read())