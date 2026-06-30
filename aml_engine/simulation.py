import aml_engine
import json
import hashlib

def get_hash(state_json):
    state_dict = json.loads(state_json)
    canonical = json.dumps(state_dict, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(canonical.encode()).hexdigest()

# 1. Initialize three independent peers
print("--- [PEER INITIALIZATION] ---")
peer_a = aml_engine.AmLEngine()
peer_b = aml_engine.AmLEngine()
peer_c = aml_engine.AmLEngine()

# 2. Schema Setup (All peers create the same table)
for p in [peer_a, peer_b, peer_c]:
    p.execute("CREATE TABLE accounts (id INT PRIMARY KEY, risk_level TEXT)")

# 3. Concurrent Mutation (Simulating Offline Work)
print("\n--- [OFFLINE MUTATION] ---")
print("Peer A: Inserting Account 101")
peer_a.execute("INSERT INTO accounts VALUES (101)")

print("Peer B: Concurrent Insert of same ID 101 (Conflict Trial)")
peer_b.execute("INSERT INTO accounts VALUES (101)")

print("Peer C: Inserting Account 102")
peer_c.execute("INSERT INTO accounts VALUES (102)")

# 4. Bidirectional Sync
print("\n--- [SYNCING PEERS] ---")
# Peer A sends to B
packet_a = peer_a.get_sync_packet()
peer_b.import_sync_packet(packet_a)

# Peer B (now has A+B) sends to C
packet_b = peer_b.get_sync_packet()
peer_c.import_sync_packet(packet_b)

# Peer C sends back to A (Closing the loop)
packet_c = peer_c.get_sync_packet()
peer_a.import_sync_packet(packet_c)

# 5. Convergence Verification
print("\n--- [CONVERGENCE REPORT] ---")
hash_a = get_hash(peer_a.get_state_json())
hash_b = get_hash(peer_b.get_state_json())
hash_c = get_hash(peer_c.get_state_json())

print(f"Peer A Hash: {hash_a}")
print(f"Peer B Hash: {hash_b}")
print(f"Peer C Hash: {hash_c}")

if hash_a == hash_b == hash_c:
    print("\nSUCCESS: All peers have converged to the exact same state!")
else:
    print("\nFAILURE: Peers have diverged.")

# 6. Show the Invariants
final_state = json.loads(peer_a.get_state_json())
print("\n--- [INVARIANT PROOFS] ---")
print(f"Total Rows in 'accounts': {len(final_state['table_data']['accounts'])}")
print(f"Uniqueness Escrow Winner for 101: {final_state['uniqueness_escrow']['accounts:101']}")