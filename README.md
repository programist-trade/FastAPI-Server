A WebSocket server built with FastAPI and Redis. This project demonstrates real-time client management, multi-worker broadcasting, and a strictly controlled graceful shutdown mechanism.

**Live Demo**: http://43.204.28.82:8000/


**Features**

WebSocket Endpoint (/ws): Handles persistent connections with connection tracking.

Heartbeat System: Automatically sends a "Heartbeat" to all active clients every 10 seconds.

Global Broadcasting: Uses Redis Pub/Sub to broadcast messages to all connected clients across multiple Uvicorn worker processes.

Graceful Shutdown: Intercepts SIGINT/SIGTERM. Waits up to 30 minutes for active clients to disconnect voluntarily. Forces shutdown only if the timeout is reached.

Dashboard: A built-in HTML/JS interface to visualize logs, test broadcasting and shutdown events.

**Setup Instructions**

Prerequisites Python 3.8+, Redis Server (Required for multi-worker broadcasting)

1. Clone the Repository - "git clone https://github.com/programist-trade/FastAPI-Server.git"

2. Create Virtual Environment

3. Install Dependencies

4. Start Redis (Ensure Redis is running.)

Running the Server (Multi-Worker) - "uvicorn main:app --host 0.0.0.0 --port 8000 --workers 4 --timeout-graceful-shutdown 1805"

**How to Test**

Open browser to http://your_server_IP:8000 or see Live Demo: http://43.204.28.82:8000/ to access the Dashboard.

1. Test Connection & Heartbeat. Click "Connect to Server". Observe the status dot turning Green. Wait 10 seconds.
   You will see an automatic log entry: Heartbeat from Worker [PID]: Server Time ...

2. Test Multi-Worker Broadcasting. Open the dashboard in two different browser tabs (or devices). In Tab 1, type a message under "Global Broadcast" and click "Broadcast to All Users".
   Verify that the message appears in the terminal window of Tab 2 immediately. The request hits one worker, publishes to Redis, and all other workers pick it up and push it to their local WebSocket clients.

3. Test Graceful Shutdown. Ensure you are Connected in the dashboard. Click the Red "Stop Server" button (or press Ctrl+C in ubuntu terminal).
   Observe the Behavior: The server does not stop immediately. It logs: System: Shutdown sequence initiated. Please disconnect. It begins a countdown (starts at 1800s).
   Click "Disconnect" in the dashboard. The server detects 0 active connections and immediately shuts down cleanly.

**Explanation of Logic**
1. Connection Management. We use a ConnectionManager class to hold active WebSocket objects in a list. Connect: Accepts socket, adds to list. Disconnect: Removes from list.
   Local Broadcast: Iterates over the list to send messages to clients connected to that specific worker process.

2. Multi-Worker Handling (Redis). Since Python processes do not share memory, Worker A cannot see Worker B's clients. We solve this with Redis Pub/Sub:
   When /notify is called, the server publishes the payload to a Redis Channel. Every Uvicorn worker runs a background redis_subscriber task.
   When a worker receives a Redis message, it forwards it to its own local WebSocket clients.

3. Graceful Shutdown Algorithm. Standard Uvicorn behavior is to kill connections immediately. We override this to meet the "Wait for Disconnect OR 30 Minutes" requirement.
   Signal Interception: We use signal.signal to catch SIGINT (Ctrl+C) and SIGTERM.
   The Monitor Loop: When a signal is caught, we start an async loop (shutdown_monitor) instead of exiting.
   Check: Is active_connections > 0? Yes: Wait 1 second. Check elapsed time. No: Exit loop immediately.
   Timeout Enforcement: If elapsed_time > 1800 (30 mins), we force the loop to break.
   Final Exit: We restore the original system signal handlers and send SIGINT to the process again, allowing Uvicorn to clean up resources and exit.
