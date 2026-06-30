import aml_engine
db = aml_engine.AmLEngine()

# Step 1: Create table
db.execute("CREATE TABLE accounts (id INT PRIMARY KEY)")

# Step 1 & 2: Insert row with Tombstone tracking
db.execute("INSERT INTO accounts VALUES (1001)")

# Step 4: Export Sync Data
packet = db.get_sync_packet()
print(f"Sync Packet Size: {len(packet)} bytes")

# Step 5: Get State for Hashing
print(f"Current State: {db.get_state_json()}")

db.execute("INSERT INTO accounts VALUES (1002)")
print(db.get_state_json())

import json
import hashlib

def generate_state_hash(state_json):
    # 1. Convert string back to a dictionary
    state_dict = json.loads(state_json)
    
    # 2. Serialize to a canonical string (sorted keys, no extra whitespace)
    # This ensures "{"a":1, "b":2}" and "{"b":2, "a":1}" result in the same hash
    canonical_json = json.dumps(state_dict, sort_keys=True, separators=(',', ':'))
    
    # 3. Hash with SHA-256
    return hashlib.sha256(canonical_json.encode('utf-8')).hexdigest()

# Get the current state
state = db.get_state_json()
state_hash = generate_state_hash(state)

print("-" * 30)
print(f"Deterministic State Hash: {state_hash}")
print("-" * 30)