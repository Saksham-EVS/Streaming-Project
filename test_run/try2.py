import json
import random
import datetime
from faker import Faker
import time

fake = Faker()

# Sample data
customers = [f"C{str(i).zfill(3)}" for i in range(1,100001)]  
branches = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Hyderabad","Kolkata","Ahmedabad","Pune","Jaipur","Lucknow"]
account_types = ["SAVINGS", "CURRENT", "LOAN"]
currencies = ["INR", "USD", "EUR", "JPY","GBP","AUD","CAD","CHF"]
card_types = ["DEBIT", "CREDIT", "PREPAID"]
transaction_types = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT"]

# Chaos parameters
chaos = {
    "late_arrival_ms": [500, 3500],
    "duplicate_probability": 0.15,
    "missing_field_probability": 0.12,
    "out_of_order_probability": 0.10,
    "burst": {
        "enabled": True,
        "probability": 0.08,
        "size": [5, 25]
    },
    "schema_drift": {
        "add_probability": 0.02,
        "remove_probability": 0.01,
        "change_type_probability": 0.02
    }
}


# State stores → essential for CDC & SCD
customer_store = {}     # full state
account_store = {}
transaction_store = {}
card_store = {}

version_store = {}      # SCD2 version for each entity (keyed by PK)



last_events_cache = {}   # for duplicate injections

# --------------------------------------------------------------------------------
# Helper Functions
# --------------------------------------------------------------------------------

def random_choice_with_none(lst, null_prob=0):
    return random.choice(lst) if random.random() > null_prob else None

def drift_add_field(obj):
    obj["drift_new_field"] = fake.word()
    return obj

def drift_remove_field(obj):
    if len(obj) > 1:
        remove_key = random.choice(list(obj.keys()))
        obj.pop(remove_key, None)
    return obj

def drift_change_type(obj):
    key = random.choice(list(obj.keys()))
    obj[key] = str(obj[key]) + "_CHANGED"
    return obj

# --------------------------------------------------------------------------------
# Transaction / Card / Account Generators
# --------------------------------------------------------------------------------


def generate_transaction(txn_id):
    
    ts = datetime.datetime(2025,12,18,8,0,0) + datetime.timedelta(minutes=random.randint(1,10000))

    # Out-of-order event logic
    if random.random() < chaos["out_of_order_probability"]:
        ts -= datetime.timedelta(days=random.randint(1,7))
    
    return {
        "transaction_id": txn_id,
        "type": random.choice(transaction_types),
        "amount": round(random.uniform(100, 100000), 2),
        "currency": random_choice_with_none(currencies),
        "timestamp": ts.isoformat()+"Z",
        "status": random.choice(["SUCCESS","FAILED","PENDING"])
    }

def generate_card(card_id):
    return {
        "card_id": card_id,
        "type": random.choice(card_types),
        "expiry_date": (datetime.datetime(2027,12,1) + datetime.timedelta(days=random.randint(0,1000))).strftime("%Y-%m"),
        "network": random.choice(["VISA","MASTERCARD","RUPAY"]),
        "limit": round(random.uniform(10000,500000),2)
    }

def generate_account(acc_id):
    return {
        "account_id": acc_id,
        "type": random.choice(account_types),
        "balance": round(random.uniform(0,1000000),2),
        "currency": random_choice_with_none(currencies),
        "transactions": [generate_transaction(f"T{acc_id[-5:]}_{i}") for i in range(random.randint(1,5))],
        "cards": [generate_card(f"CD{acc_id[-3:]}_{i}") for i in range(random.randint(0,2))]
    }

# --------------------------------------------------------------------------------
# Customer Generator (with masking + schema drift + null fields)
# --------------------------------------------------------------------------------

def generate_customer(cust_id):
    
    base = {
        "customer_id": cust_id,
        "name": f"Customer_{cust_id}",
        "dob": (datetime.datetime(1970,1,1) +
                datetime.timedelta(days=random.randint(10000,20000))).strftime("%Y-%m-%d"),
        "email": f"{cust_id.lower()}@bank.com",
        "phone": f"+91{random.randint(6000000000,9999999999)}",
        "branch": random.choice(branches),
        "accounts": [
            generate_account(f"A{cust_id[-3:]}_{i}")
            for i in range(random.randint(1,3))
        ]
    }
    
    # Missing fields
    for k in list(base.keys()):
        if random.random() < chaos["missing_field_probability"]:
            base[k] = None
            
    
            
    # Schema Drift
    r = random.random()
    if r < chaos["schema_drift"]["add_probability"]:
        base = drift_add_field(base)
    elif r < chaos["schema_drift"]["add_probability"] + chaos["schema_drift"]["remove_probability"]:
        base = drift_remove_field(base)
    elif r < chaos["schema_drift"]["add_probability"] + chaos["schema_drift"]["remove_probability"] + chaos["schema_drift"]["change_type_probability"]:
        base = drift_change_type(base)
    
    return base

# --------------------------------------------------------------------------------
# Streaming Loop
# --------------------------------------------------------------------------------

def run_stream():
    print("🔥 Real-Time Banking Stream Generator Started...")

    while True:

        # Stream delay (late arrival simulation)
        time.sleep(random.randint(*chaos["late_arrival_ms"]) / 1000)

        # Burst Mode
        event_count = 1
        if chaos["burst"]["enabled"] and random.random() < chaos["burst"]["probability"]:
            event_count = random.randint(*chaos["burst"]["size"])

        for _ in range(event_count):
            cust_id = random.choice(customers)
            
            # Duplicate event
            if random.random() < chaos["duplicate_probability"] and cust_id in last_events_cache:
                evt = last_events_cache[cust_id]
                print(f"[DUPLICATE] {json.dumps(evt)}")
                continue

            evt = generate_customer(cust_id)
            last_events_cache[cust_id] = evt

            print(json.dumps(evt))
            
# --------------------------------------------------------------------------------
# Execution
# --------------------------------------------------------------------------------

if __name__ == "__main__":
    run_stream()