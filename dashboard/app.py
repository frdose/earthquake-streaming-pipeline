from flask import Flask, jsonify, render_template
import json
import os
import glob

app = Flask(__name__)

OUTPUT_DIR = "/tmp/earthquake_results"

def load_all_batches():
    all_events = []
    files = sorted(glob.glob(f"{OUTPUT_DIR}/batch_*.json"))
    for f in files:
        try:
            with open(f) as fh:
                data = json.load(fh)
                if isinstance(data, list):
                    all_events.extend(data)
        except Exception as e:
            print(f"Error reading {f}: {e}")
    print(f"Loaded {len(all_events)} events from {len(files)} batch files")
    return all_events

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/api/data")
def get_data():
    events = load_all_batches()

    if not events:
        return jsonify({
            "events": [],
            "stats": {"total": 0, "anomalies": 0, "zones": 0, "avg_mag": 0, "max_mag": 0},
            "anomalies": [],
            "zones": {}
        })

    # Filter out bad records
    events = [e for e in events if e.get("lat") and e.get("lon") and e.get("mag")]

    anomalies = [e for e in events if e.get("is_anomaly")]

    zones = {}
    for e in events:
        z = e.get("seismic_zone", "unknown")
        zones[z] = zones.get(z, 0) + 1

    mags = [e["mag"] for e in events if e.get("mag")]

    stats = {
        "total":     len(events),
        "anomalies": len(anomalies),
        "zones":     len([z for z in zones if "zone" in z]),
        "avg_mag":   round(sum(mags) / len(mags), 2) if mags else 0,
        "max_mag":   round(max(mags), 2) if mags else 0,
    }

    return jsonify({
        "events":    events,
        "stats":     stats,
        "anomalies": anomalies,
        "zones":     zones
    })

@app.route("/api/status")
def status():
    files = sorted(glob.glob(f"{OUTPUT_DIR}/batch_*.json"))
    return jsonify({
        "batch_files": len(files),
        "output_dir":  OUTPUT_DIR,
        "files":       [os.path.basename(f) for f in files[-5:]]
    })

if __name__ == "__main__":
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    print(f"Starting TREMOR dashboard on port 5000")
    print(f"Looking for data in: {OUTPUT_DIR}")
    app.run(host="0.0.0.0", port=5000, debug=True)