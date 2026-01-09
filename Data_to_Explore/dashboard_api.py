# dashboard_api.py
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from kafka import KafkaConsumer
import json
import threading
import uvicorn

app = FastAPI()

# =========================
# CORS (Angular friendly)
# =========================
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

# =========================
# In-memory storage
# =========================
latest_data = {}
historical = []

# =========================
# Kafka Consumer Thread
# =========================
def consume_kafka():
    consumer = KafkaConsumer(
        'dashboard-weather-data',
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',   # IMPORTANT for testing
        group_id='simple-dashboard-v1', # change group to avoid old offsets
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )

    print("✅ Kafka Consumer démarré (dashboard-weather-data)")

    for msg in consumer:
        try:
            weather_data = msg.value  # ✅ DIRECT DATA (no complete_data)

            # Update latest data
            latest_data.clear()
            latest_data.update(weather_data)

            # Append to history
            historical.append(weather_data)

            # Keep last 50 records
            if len(historical) > 50:
                historical.pop(0)

            print(
                f"📥 ID: {weather_data.get('source_id')} | "
                f"Temp: {weather_data.get('current_temperature')}°C | "
                f"Risk: {weather_data.get('risk_classification', {}).get('risk_level')}"
            )

        except Exception as e:
            print(f"❌ Kafka processing error: {e}")

# Start Kafka consumer in background
kafka_thread = threading.Thread(target=consume_kafka, daemon=True)
kafka_thread.start()

# =========================
# API Routes
# =========================
@app.get("/")
def home():
    return {
        "message": "Dashboard API",
        "status": "running",
        "endpoints": ["/current", "/history", "/alerts"]
    }

@app.get("/current")
def get_current():
    """Return latest weather data"""
    if latest_data:
        return latest_data
    return {"error": "No data yet"}

@app.get("/history")
def get_history(limit: int = 10):
    """Return last N records"""
    return {
        "count": len(historical),
        "data": historical[-limit:] if historical else []
    }

@app.get("/alerts")
def get_alerts():
    """Return last risky events"""
    alerts = []

    for data in historical[-20:]:
        risk_info = data.get("risk_classification", {})
        risk_level = risk_info.get("risk_level", "normal")

        if risk_level != "normal":
            alerts.append({
                "id": data.get("source_id"),
                "timestamp": data.get("source_timestamp"),
                "temperature": data.get("current_temperature"),
                "risk": risk_level,
                "description": risk_info.get("risk_description")
            })

    return {
        "count": len(alerts),
        "alerts": alerts
    }

# =========================
# Run API
# =========================
if __name__ == "__main__":
    print("🌐 Dashboard API running on http://localhost:8001")
    uvicorn.run(app, host="0.0.0.0", port=8001)
