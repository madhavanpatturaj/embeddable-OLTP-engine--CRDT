import aml_engine
import json
import hashlib

def print_header(text):
    print(f"\n{'='*60}\n{text}\n{'='*60}")

# Helper to extract the PeerID string from the engine's status
def get_peer_id(engine):
    return engine.status().split("PeerID: ")[1].split(" |")[0]

# --- PHASE 1: SETUP ---
print_header("PHASE 1: NETWORK PARTITION")

# Now passing 'is_private=True' to satisfy the new Rust constructor
peer_a = aml_engine.AmLEngine(is_private=True)
peer_b = aml_engine.AmLEngine(is_private=True)

id_a = get_peer_id(peer_a)
id_b = get_peer_id(peer_b)

# To allow them to sync later, they MUST authorize each other now
peer_a.authorize_peer(id_b)
peer_b.authorize_peer(id_a)

schema_sql = "CREATE TABLE suspects (id INT PRIMARY KEY, name TEXT, risk_score INT)"
peer_a.execute(schema_sql)
peer_b.execute(schema_sql)
print(f"Peers A ({id_a[:8]}) and B ({id_b[:8]}) initialized and cross-authorized.")

# --- PHASE 2: MUTATION ---
print_header("PHASE 2: CONCURRENT MUTATION (Offline)")
print("[Peer A] Inserting 101: 'Alice'")
peer_a.execute("INSERT INTO suspects VALUES (101, 'Alice', 50)")

print("[Peer B] Inserting 101: 'Bob' (Collision!)")
peer_b.execute("INSERT INTO suspects VALUES (101, 'Bob', 99)")

# --- PHASE 3: SYNC ---
print_header("PHASE 3: RECONNECTION & PROTECTED SYNC")

packet_a = peer_a.get_sync_packet()
packet_b = peer_b.get_sync_packet()

# Fixed: Now passing the source_peer_id so the Rust engine can verify access
print(f"Peer B importing packet from Peer A ({id_a[:8]})...")
peer_b.import_sync_packet(packet_a, id_a)

print(f"Peer A importing packet from Peer B ({id_b[:8]})...")
peer_a.import_sync_packet(packet_b, id_b)

print_header("PHASE 4: FINAL CONVERGENCE")
state_a = json.loads(peer_a.get_state_json())
state_b = json.loads(peer_b.get_state_json())

hash_a = hashlib.sha256(json.dumps(state_a, sort_keys=True).encode()).hexdigest()
hash_b = hashlib.sha256(json.dumps(state_b, sort_keys=True).encode()).hexdigest()

print(f"Peer A Hash: {hash_a[:16]}")
print(f"Peer B Hash: {hash_b[:16]}")

if hash_a == hash_b:
    print("\nSUCCESS: Private network converged deterministically!")