import aml_engine

# 1. Initialize Peers as "Private"
investigator_1 = aml_engine.AmLEngine(is_private=True)
investigator_2 = aml_engine.AmLEngine(is_private=True)
hacker_peer = aml_engine.AmLEngine(is_private=True)

# Get their unique IDs
id_1 = str(investigator_1.status().split(": ")[1])
id_2 = str(investigator_2.status().split(": ")[1])

# 2. Authorization Step (The Protected System)
# Only allow investigator_2 to talk to investigator_1
investigator_1.authorize_peer(id_2)
print(f"Investigator 1 authorized Peer: {id_2}")

# 3. Scenario: Protected Sync
print("\n[Scenario 1] Authorized Sync")
packet_2 = investigator_2.get_sync_packet()
try:
    # This works because id_2 is authorized
    investigator_1.import_sync_packet(packet_2, id_2)
    print("Result: Sync Success!")
except Exception as e:
    print(f"Result: {e}")

# 4. Scenario: Blocked Sync
print("\n[Scenario 2] Unauthorized Access Attempt")
packet_x = hacker_peer.get_sync_packet()
hacker_id = "9999999999" # An unknown ID
try:
    # This will FAIL because hacker_id is not in the list
    investigator_1.import_sync_packet(packet_x, hacker_id)
except Exception as e:
    print(f"Result: Blocked! {e}")

    import aml_engine

# Peer A is private
db_a = aml_engine.AmLEngine(is_private=True)
# Peer B
db_b = aml_engine.AmLEngine(is_private=False)
id_b = db_b.status().split("PeerID: ")[1].split(" |")[0]

# Try to sync B -> A (Should fail)
try:
    db_a.import_sync_packet(db_b.get_sync_packet(), id_b)
except Exception as e:
    print(f"Caught expected error: {e}")

# Authorize B and try again (Should succeed)
db_a.authorize_peer(id_b)
db_a.import_sync_packet(db_b.get_sync_packet(), id_b)
print("Sync successful after authorization!")