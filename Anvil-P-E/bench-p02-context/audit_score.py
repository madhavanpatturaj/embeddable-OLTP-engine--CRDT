import json

def audit():
    try:
        with open("l3_report.json", "r") as f:
            data = json.load(f)
            
        # Extract the axes data
        axes = data.get("score", {}).get("axes", {})
        
        print("--- PERFORMANCE AUDIT ---")
        for metric, value in axes.items():
            print(f"{metric:<20}: {value}")
            
    except FileNotFoundError:
        print("Error: l3_report.json not found. Run the benchmark first!")

if __name__ == "__main__":
    audit()