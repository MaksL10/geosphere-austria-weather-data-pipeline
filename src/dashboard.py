import os
from dotenv import load_dotenv
from datetime import datetime, timezone
from pymongo import MongoClient

load_dotenv()

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
DB_NAME = os.getenv("MONGO_DB", "city_database")
HEALTH_COLLECTION = os.getenv("MONGO_COLLECTION_HEALTH", "system_health")
ALERT_COLLECTION = os.getenv("MONGO_COLLECTION_ALERT", "alert_collection")

# 2. install connection to DB

client = MongoClient(MONGO_URI, tz_aware=True)
db = client[DB_NAME]
alert_col = db[ALERT_COLLECTION]
health_col = db[HEALTH_COLLECTION]

def show_dashboards():

    print("=" * 40)
    print("     SYSTEM HEALTH DASHBOARD")
    print("=" * 40)

    COMPONENTS = ["producer", "consumer", "transformer", "alert"]
    for component in COMPONENTS:
        entry = health_col.find_one({"component": component})
        if entry is None:
            status = "Never started ❌"
        else:
            now = datetime.now(timezone.utc)
            diff = (now - entry["last_seen"]).total_seconds() / 60 # in minutes

            if diff < 15:
                status = "Running ✅"
            elif diff < 60:
                status = "Idle ⚠️"
            else:
                status = "Down ❌"

        print(f"{component}: {status}")

    print("\n" + "=" * 40)
    print("     ACTIVE ALERTS")
    print("=" * 40)
    active_alerts = list(alert_col.find({"active": True}))
    if not active_alerts:
        print("No active alerts ✅")
    else:
        for alert in active_alerts:
            print(f'[WARNING] Station {alert["station_id"]}:'
                  f'{alert["parameter"]} = {alert["value"]}')

if __name__ == "__main__":
    show_dashboards()
    client.close()