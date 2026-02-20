import json
import random
import time
import datetime
import csv
from faker import Faker

fake = Faker()

# -------------------------------------------------------------------------
# CONFIG
# -------------------------------------------------------------------------

branches = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Hyderabad"]
account_types = ["SAVINGS", "CURRENT", "LOAN"]
currencies = ["INR", "USD", "EUR"]
card_types = ["DEBIT", "CREDIT"]
txn_types = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT"]

customers = [f"C{str(i).zfill(3)}" for i in range(251,351)]

chaos = {
    "late_arrival_ms": [300, 5000],
    "duplicate_probability": 0.10,
    "burst_probability": 0.10,
    "burst_range": [5, 20],
    "out_of_order_probability": 0.15,
    "missing_field_probability": 0.10,
    "schema_drift_probability": 0.02,
}

# State stores → essential for CDC & SCD2
customer_store = {}     
account_store = {}
transaction_store = {}
card_store = {}

version_store = {}      # SCD2 version per entity PK

# Storage for debug CSV
event_buffer = []


# -------------------------------------------------------------------------
# Helpers
# -------------------------------------------------------------------------

def now_ts():
    return datetime.datetime.utcnow().isoformat() + "Z"

def random_choice_with_none(lst, prob=0.05):
    return random.choice(lst) if random.random() > prob else None

def bump_version(entity, pk):
    key = f"{entity}:{pk}"
    version_store[key] = version_store.get(key, 0) + 1
    return version_store[key]

def apply_missing_fields(payload, optional_fields):
    """Null out ONLY optional fields — never PKs."""
    for k in list(payload.keys()):
        if k in optional_fields and random.random() < chaos["missing_field_probability"]:
            payload[k] = None
    return payload

def apply_schema_drift(payload):
    """Only add new random columns. Never remove PKs."""
    if random.random() < chaos["schema_drift_probability"]:
        payload[f"extra_col_{random.randint(1,999)}"] = fake.word()
    return payload

# -------------------------------------------------------------------------
# ENTITY GENERATORS
# -------------------------------------------------------------------------

# Which fields are allowed to be null/chaotic
optional_customer = ["name", "dob", "email", "phone", "branch"]
optional_account = ["type", "balance", "currency"]
optional_card = ["type", "expiry", "network"]
optional_txn = ["type", "amount", "currency", "status", "timestamp"]

# Primary key fields must NEVER be touched
protected_customer = ["customer_id"]
protected_account = ["customer_id", "account_id"]
protected_card = ["account_id", "card_id"]
protected_txn = ["transaction_id", "account_id"]


def gen_customer_base(cust_id):
    base = {
        "customer_id": cust_id,
        "name": f"Customer_{cust_id}",
        "dob": fake.date_of_birth(minimum_age=25, maximum_age=70).isoformat(),
        "email": f"{cust_id.lower()}@bank.com",
        "phone": f"+91{random.randint(6000000000,9999999999)}",
        "branch": random.choice(branches),
    }

    base = apply_missing_fields(base, optional_customer)
    base = apply_schema_drift(base)
    return base

def gen_account_base(cust_id, acc_idx):
    acc_id = f"A{cust_id[-3:]}_{acc_idx}"

    base = {
        "customer_id": cust_id,
        "account_id": acc_id,
        "type": random.choice(account_types),
        "balance": round(random.uniform(500, 500000), 2),
        "currency": random.choice(currencies),
    }

    base = apply_missing_fields(base, optional_account)
    base = apply_schema_drift(base)
    return base

def gen_card_base(acc_id, card_idx):
    base = {
        "account_id": acc_id,
        "card_id": f"CD{acc_id[-3:]}_{card_idx}",
        "type": random.choice(card_types),
        "expiry": (datetime.datetime.now() +
                  datetime.timedelta(days=random.randint(300,1500))).strftime("%Y-%m"),
        "network": random.choice(["VISA", "MASTERCARD", "RUPAY"]),
    }

    base = apply_missing_fields(base, optional_card)
    base = apply_schema_drift(base)
    return base

def gen_txn_base(acc_id, serial):
    ts = datetime.datetime.now() - datetime.timedelta(minutes=random.randint(0, 6000))

    if random.random() < chaos["out_of_order_probability"]:
        ts -= datetime.timedelta(days=random.randint(1, 3))

    base = {
        "transaction_id": f"T{acc_id[-5:]}_{serial}",
        "account_id": acc_id,
        "type": random.choice(txn_types),
        "amount": round(random.uniform(100, 100000), 2),
        "currency": random_choice_with_none(currencies),
        "timestamp": ts.isoformat() + "Z",
        "status": random.choice(["SUCCESS","FAILED","PENDING"])
    }

    base = apply_missing_fields(base, optional_txn)
    base = apply_schema_drift(base)
    return base

# -------------------------------------------------------------------------
# CDC / SCD2 EVENT EMITTER
# -------------------------------------------------------------------------

def emit_event(entity, op_type, pk, before=None, after=None):
    version = bump_version(entity, pk)

    event = {
        "entity": entity,
        "op_type": op_type,
        "pk": pk,
        "version": version,
        "event_ts": now_ts(),
        "ingestion_ts": now_ts(),
        "scd": {
            "valid_from": now_ts(),
            "valid_to": None if op_type != "DELETE" else now_ts(),
            "is_current": op_type != "DELETE"
        }
    }

    if op_type == "INSERT":
        event["after"] = after

    elif op_type == "UPDATE":
        diff = {k: after[k] for k in after if before.get(k) != after.get(k)}
        event["before"] = before
        event["after"] = after
        event["changes"] = diff

    elif op_type == "DELETE":
        event["before"] = before

    # send event to console
    print(json.dumps(event))

    # buffer for debug CSV
    event_buffer.append(event)


# -------------------------------------------------------------------------
# CDC LOGIC PER ENTITY
# -------------------------------------------------------------------------

def process_customer(cust_id):
    global customer_store

    op = random.choices(["INSERT", "UPDATE", "DELETE"], [0.45, 0.45, 0.10])[0]

    if op == "INSERT" or cust_id not in customer_store:
        data = gen_customer_base(cust_id)
        customer_store[cust_id] = data
        emit_event("customer", "INSERT", cust_id, after=data)
        return

    if op == "DELETE":
        before = customer_store.get(cust_id)
        emit_event("customer", "DELETE", cust_id, before=before)
        customer_store.pop(cust_id, None)
        return

    before = customer_store[cust_id].copy()
    after = before.copy()

    for f in random.sample([x for x in after.keys() if x not in protected_customer], k=random.randint(1,2)):
        if f == "branch":
            after[f] = random.choice(branches)
        else:
            after[f] = fake.word()

    customer_store[cust_id] = after
    emit_event("customer", "UPDATE", cust_id, before=before, after=after)


def process_account(customer_id):
    global account_store

    for idx in range(random.randint(1,3)):
        key = f"{customer_id}:{idx}"
        op = random.choices(["INSERT","UPDATE","DELETE"], [0.50,0.40,0.10])[0]

        if op == "INSERT" or key not in account_store:
            data = gen_account_base(customer_id, idx)
            account_store[key] = data
            emit_event("account", "INSERT", key, after=data)
            continue

        if op == "DELETE":
            before = account_store[key]
            emit_event("account", "DELETE", key, before=before)
            account_store.pop(key, None)
            continue

        before = account_store[key].copy()
        after = before.copy()

        field = random.choice(["balance","currency"])
        after[field] = round(random.uniform(500,500000),2) if field=="balance" else random.choice(currencies)

        account_store[key] = after
        emit_event("account", "UPDATE", key, before=before, after=after)


def process_cards(account_key):
    global card_store

    for idx in range(random.randint(0,2)):
        key = f"{account_key}:card:{idx}"
        acc_id = account_key.split(":")[0]

        op = random.choices(["INSERT","UPDATE","DELETE"], [0.5,0.4,0.1])[0]

        if op == "INSERT" or key not in card_store:
            data = gen_card_base(acc_id, idx)
            card_store[key] = data
            emit_event("card", "INSERT", key, after=data)
            continue

        if op == "DELETE":
            before = card_store[key]
            emit_event("card", "DELETE", key, before=before)
            card_store.pop(key, None)
            continue

        before = card_store[key].copy()
        after = before.copy()

        after["limit"] = round(random.uniform(20000,500000),2)

        card_store[key] = after
        emit_event("card", "UPDATE", key, before=before, after=after)


def process_transactions(account_key):
    global transaction_store

    acc_id = account_key.split(":")[0]

    for serial in range(random.randint(1,4)):
        txn_id = f"{acc_id}:{serial}"

        op = random.choices(["INSERT","UPDATE","DELETE"], [0.70,0.20,0.10])[0]

        if op == "INSERT" or txn_id not in transaction_store:
            data = gen_txn_base(acc_id, serial)
            transaction_store[txn_id] = data
            emit_event("transaction", "INSERT", txn_id, after=data)
            continue

        if op == "DELETE":
            before = transaction_store[txn_id]
            emit_event("transaction", "DELETE", txn_id, before=before)
            transaction_store.pop(txn_id, None)
            continue

        before = transaction_store[txn_id].copy()
        after = before.copy()

        after["status"] = random.choice(["SUCCESS","FAILED","PENDING"])
        after["amount"] = round(random.uniform(50,90000),2)

        transaction_store[txn_id] = after
        emit_event("transaction", "UPDATE", txn_id, before=before, after=after)

def run_debug_window(minutes=1):
    end_time = time.time() + minutes * 60

    while time.time() < end_time:
        cust_id = random.choice(customers)
        process_customer(cust_id)
        process_account(cust_id)

        for i in range(3):
            acc_key = f"{cust_id}:{i}"
            if acc_key in account_store:
                process_cards(acc_key)
                process_transactions(acc_key)

        time.sleep(0.2)  # small delay, optional



# -------------------------------------------------------------------------
# MAIN STREAM LOOP
# -------------------------------------------------------------------------

def stream():
    print("🔥 CDC + SCD2 Banking Stream Started...")

    while True:
        time.sleep(random.randint(*chaos["late_arrival_ms"]) / 1000)

        batch = 1
        if random.random() < chaos["burst_probability"]:
            batch = random.randint(*chaos["burst_range"])

        for _ in range(batch):
            cust_id = random.choice(customers)

            process_customer(cust_id)
            process_account(cust_id)

            for idx in range(3):
                acc_key = f"{cust_id}:{idx}"
                if acc_key in account_store:
                    process_cards(acc_key)
                    process_transactions(acc_key)


# -------------------------------------------------------------------------
# CSV DEBUG EXPORTER
# -------------------------------------------------------------------------

def export_events_to_csv(minutes=1, filename="debug_events.csv"):
    cutoff = datetime.datetime.utcnow() - datetime.timedelta(minutes=minutes)

    with open(filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "entity","op_type","pk","version",
            "event_ts","ingestion_ts",
            "valid_from","valid_to","is_current",
            "before","after","changes"
        ])

        for e in event_buffer:
            event_ts = datetime.datetime.fromisoformat(e["event_ts"].replace("Z",""))
            if event_ts >= cutoff:
                writer.writerow([
                    e["entity"],
                    e["op_type"],
                    e["pk"],
                    e["version"],
                    e["event_ts"],
                    e["ingestion_ts"],
                    e["scd"]["valid_from"],
                    e["scd"]["valid_to"],
                    e["scd"]["is_current"],
                    json.dumps(e.get("before")),
                    json.dumps(e.get("after")),
                    json.dumps(e.get("changes"))
                ])

    print(f"CSV Exported → {filename}")

# -------------------------------------------------------------------------
if __name__ == "__main__":
    mode = input("Enter mode [stream/debug]: ").strip().lower()

    if mode == "debug":
        print("Running in DEBUG → Capturing events into CSV")
        run_debug_window(minutes=1)   # controlled capturing
        export_events_to_csv(minutes=1)
    
    else:
        print("Running STREAM → Infinite CDC/SCD2 generator")
        stream()
