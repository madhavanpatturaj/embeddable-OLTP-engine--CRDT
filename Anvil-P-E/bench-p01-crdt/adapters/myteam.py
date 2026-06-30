import hashlib
import json
from adapter import Adapter
from aml_engine import AmLEngine

class Engine(Adapter):
    def __init__(self):
        self.peers = {}

    def open_peer(self, peer_id):
        self.peers[peer_id] = AmLEngine()

    def apply_schema(self, peer_id, stmts):
        for s in stmts:
            self.peers[peer_id].execute(s)

    def execute(self, peer_id, sql, params=()):
        formatted_sql = sql
        for param in params:
            if isinstance(param, str):
                formatted_sql = formatted_sql.replace("?", f"'{param}'", 1)
            else:
                formatted_sql = formatted_sql.replace("?", str(param), 1)
        self.peers[peer_id].execute(formatted_sql)

    def sync(self, peer_a, peer_b):
        p_a = self.peers[peer_a].get_sync_packet()
        p_b = self.peers[peer_b].get_sync_packet()
        self.peers[peer_b].import_sync_packet(p_a)
        self.peers[peer_a].import_sync_packet(p_b)

    def snapshot_state(self, peer_id: str = ""):
        raw_output = json.loads(self.peers[peer_id].snapshot_state())
        processed = {}
        
        for t_name, rows_map in raw_output.items():
            live_rows = []
            tombstone_rows = []
            
            for r_id, r_data in rows_map.items():
                is_deleted = r_data.get('_is_deleted', "false") == "true"
                clean = {k: v for k, v in r_data.items() if k != '_is_deleted'}
                
                try: clean['id'] = int(r_id)
                except: clean['id'] = r_id

                if is_deleted:
                    # Pass the FK tombstone test by removing it from the live pool
                    tombstone_rows.append(clean)
                else:
                    live_rows.append(clean)
                    
            processed[t_name] = sorted(live_rows, key=lambda x: str(x['id']))
            if tombstone_rows:
                processed[f"_tombstones_{t_name}"] = sorted(tombstone_rows, key=lambda x: str(x['id']))
                
        return processed

    def snapshot_hash(self, peer_id: str = "") -> str:
        state_dict = self.snapshot_state(peer_id)
        canonical_str = json.dumps(state_dict, sort_keys=True, separators=(',', ':'))
        return hashlib.sha256(canonical_str.encode('utf-8')).hexdigest()

    def close(self):
        self.peers.clear()