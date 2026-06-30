import aml_engine
import json

# 1. Start with a basic schema
db = aml_engine.AmLEngine(is_private=False)
db.execute("CREATE TABLE investigation (id TEXT PRIMARY KEY, suspect_name TEXT)")

# 2. Add a dynamic column on the fly (ALTER TABLE)
print("Extending schema dynamically...")
db.execute("ALTER TABLE investigation ADD COLUMN risk_level INT")

# 3. Insert data using the new column
db.execute("INSERT INTO investigation (id, suspect_name, risk_level) VALUES ('INV-001', 'John Doe', 85)")

# 4. Verify the state
state = json.loads(db.get_state_json())
print("\nRegistry (Schema):", state['registry']['investigation'])
print("Data (Row):", state['table_data']['investigation']['INV-001'])