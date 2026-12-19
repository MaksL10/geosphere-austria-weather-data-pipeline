import os
import yaml
import time
from pymongo import MongoClient
from datetime import datetime, timezone
from dotenv import load_dotenv

# 1. Load enviroment variables & config
load_dotenv()
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
config_path = os.path.join(BASE_DIR, "config", "config.yaml")

with open(config_path, "r") as f:
    config = yaml.safe_load(f)

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017/")
DB_NAME = os.getenv("MONGO_DB", "city_database")
RAW_COLLECTION = os.getenv("MONGO_COLLECTION_RAW", "weather_data")
CLEAN_COLLECTION = os.getenv("MONGO_COLLECTION_PROCESSED", "weather_processed")
HEALTH_COLLECTION = os.getenv("MONGO_COLLECTION_HEALTH", "system_health")
VALID_FLAGS = config["quality"]["valid_flags"]
INTERVAL = config["api"]["interval_minutes"]

# 2. Establish connection to Mongo DB
client = MongoClient(MONGO_URI)
db = client[DB_NAME]
raw_col = db[RAW_COLLECTION]
clean_col = db[CLEAN_COLLECTION]
health_col = db[HEALTH_COLLECTION]

def ensure_indexes():
    clean_col.create_index(
        [("station_id", 1), ("timestamp", 1)],
        unique=True
    )

def transform_document(raw_doc):
    """Transform one raw GeoSpheredocument into flat record - one per station per timestamp."""
    timestamps = raw_doc.get("timestamps", [])

    records = []

    for feature in raw_doc.get("features", []):
        properties = feature.get("properties", {})
        station_id = str(properties.get("station"))
        parameters = properties.get("parameters", {})

        # one record per timestamp
        for i, timestamp in enumerate(timestamps):
            # Build flat record for this station and timestamp
            record = {
                "station_id": station_id,
                "timestamp": timestamp
            }

            for param_key, param_value in parameters.items():
                if param_key.endswith("_flag"):
                    continue
                data = param_value.get("data", [None])
                value = data[i] if i < len(data) else None

                # get the associated flag (for example - tl_flag for tl)
                flag_key = f"{param_key.lower()}_flag"
                flag_data = parameters.get(flag_key, {}).get("data", [])
                flag = flag_data[i] if i < len(flag_data) else None

                if flag not in VALID_FLAGS:
                    value = None

                record[param_key] = value
                record[flag_key] = flag

            records.append(record)

    return records

def transform_unprocessed():
    """Find and transform all raw documents not yet processed"""
    # Only fetch documents where 'processed' field is not True
    # 1. Step: get the newest raw-data document
    unprocessed = raw_col.find({"processed": {"$ne": True}})
    count = 0

    for raw_doc in unprocessed:
        records = transform_document(raw_doc)
    
        for record in records:
            # Avoid duplicates: only insert if station + timestamp not already in clean collection
            exists = clean_col.find_one({
                "station_id": record["station_id"],
                "timestamp": record["timestamp"]
            })

            if not exists:
                clean_col.insert_one(record)
                print(f"[Saved] Station {record['station_id']} | {record['timestamp']}")
            else:
                print(f"[Skipped]  Station {record['station_id']} | {record['timestamp']} already exists")

        # Mark raw document as processed
        raw_col.update_one(
            {"_id": raw_doc["_id"]},
            {"$set": {"processed": True}}
        )
        count += 1

    print("-" * 50)

def write_heartbeat(component: str):
    health_col.update_one(
        {"component": component},
        {"$set": {
            "status": "ok",
            "last_seen": datetime.now(timezone.utc)
        }},
        upsert = True
    )

if __name__ == "__main__":
    print("Transformer started. Exit with CTRL+C.\n")
    try:
        ensure_indexes()
        
        while True:
            transform_unprocessed()
            write_heartbeat("transformer")
            print(f"Waiting {INTERVAL} minutes... \n")
            time.sleep(INTERVAL * 60)
    except KeyboardInterrupt:
        print("\nTransformer manually stopped.")
    finally:
        client.close()