# main.py
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from typing import List
import json

app = FastAPI()

# Allow your frontend port to communicate with the backend
app.add_middleware(
    CORSMiddleware,
    allow_origins=["http://localhost:5173", "http://localhost:3000"], 
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# In-memory database representation
cases_db = [
  { "id": 'TX-9021', "Entity": 'Aegis Holdings', "RiskScore": 88, "Type": 'Layering', "Status": 'Under Review', "AssignedPeer": 'Peer_Node_Alpha', "Timestamp": '10m ago' },
  { "id": 'TX-4412', "Entity": 'Zeta Trust LLC', "RiskScore": 94, "Type": 'Structuring', "Status": 'Flagged', "AssignedPeer": 'Local_Node', "Timestamp": '2m ago' }
]

# Track connected peers
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.remove(websocket)

    async def broadcast(self, message: str):
        for connection in self.active_connections:
            await connection.send_text(message)

manager = ConnectionManager()

@app.get("/api/cases")
def get_cases():
    return cases_db

@app.get("/api/peers")
def get_peers():
    return [
        {"id": 'Local_Node', "name": 'Local Node (You)', "status": 'Online', "role": 'Validator'},
        {"id": 'Peer_Node_Alpha', "name": 'Peer Node Alpha', "status": 'Online', "role": 'Peer'}
    ]

@app.websocket("/ws/aml-sync")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            data = await websocket.receive_text()
            message = json.loads(data)
            
            # Update local memory state
            for c in cases_db:
                if c["id"] == message["caseId"]:
                    c["Status"] = message["newStatus"]
                    c["AssignedPeer"] = message["peerId"]
            
            # Broadcast state mutation to all other connected peer windows/systems
            await manager.broadcast(json.dumps(message))
    except WebSocketDisconnect:
        manager.disconnect(websocket)