import json
import random
import time
import datetime
from faker import Faker

fake = Faker()

# ------------------------------------------------------------------------------
# CONFIG
# ------------------------------------------------------------------------------

branches = ["Mumbai", "Delhi", "Bengaluru", "Chennai", "Hyderabad"]
account_types = ["SAVINGS", "CURRENT", "LOAN"]
currencies = ["INR", "USD", "EUR"]
card_types = ["DEBIT", "CREDIT"]
txn_types = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT"]

customers = [f"C{str(i).zfill(3)}" for i in range(251,351)]

chaos = {
    "late_arrival_ms": [300, 2000],
    "duplicate_probability": 0.10,
    "burst_probability": 0.10,
    "burst_range": [5, 20],
    "out_of_order_probability": 0.10,
    "missing_field_probability": 0.08,
    "schema_drift_probability": 0.02,
}

# State stores → essential for CDC & SCD
customer_store = {}     # full state
account_store = {}
transaction_store = {}
card_store = {}

version_store = {}      # SCD2 version for each entity (keyed by PK)

# ------------------------------------------------------------------------------

def now_ts():
    return datetime.datetime.utcnow().isoformat() + "Z"

def random_choice_with_none(lst, prob=0.05):
    return random.choice(lst) if random.random() > prob else None

# ------------------------------------------------------------------------------

# -------------------------
# ENTITY GENERATORS
# -------------------------

def gen_customer_base(cust_id):
    return {
        "customer_id": cust_id,
        "name": f"Customer_{cust_id}",
        "dob": fake.date_of_birth(minimum_age=25, maximum_age=70).isoformat(),
        "email": f"{cust_id.lower()}@bank.com",
        "phone": f"+91{random.randint(6000000000,9999999999)}",
        "branch": random.choice(branches),
    }

def gen_account_base(cust_id, acc_idx):
    acc_id = f"A{cust_id[-3:]}_{acc_idx}"
    return {
        "customer_id": cust_id,
        "account_id": acc_id,
        "type": random.choice(account_types),
        "balance": round(random.uniform(500, 500000),2),
        "currency": random.choice(currencies),
    }

def gen_card_base(acc_id, card_idx):
    return {
        "account_id": acc_id,
        "card_id": f"CD{acc_id[-3:]}_{card_idx}",
        "type": random.choice(card_types),
        "expiry": (datetime.datetime.now() +
                   datetime.timedelta(days=random.randint(300,1500))).strftime("%Y-%m"),
        "network": random.choice(["VISA", "MASTERCARD", "RUPAY"]),
    }

def gen_txn_base(acc_id, serial):
    ts = datetime.datetime.now() - datetime.timedelta(minutes=random.randint(0, 6000))

    # simulate out-of-order
    if random.random() < chaos["out_of_order_probability"]:
        ts -= datetime.timedelta(days=random.randint(1,3))

    return {
        "transaction_id": f"T{acc_id[-5:]}_{serial}",
        "account_id": acc_id,
        "type": random.choice(txn_types),
        "amount": round(random.uniform(100, 100000),2),
        "currency": random_choice_with_none(currencies),
        "timestamp": ts.isoformat() + "Z",
        "status": random.choice(["SUCCESS", "FAILED", "PENDING"])
    }

# ------------------------------------------------------------------------------
# CDC / SCD EVENT EMITTER
# ------------------------------------------------------------------------------

def emit_event(entity, op_type, pk, new_data=None, changed_fields=None):
    key = f"{entity}:{pk}"

    # Increment version for SCD Type 2
    version_store[key] = version_store.get(key, 0) + 1

    event = {
        "entity": entity,
        "op_type": op_type,                         # INSERT / UPDATE / DELETE
        "pk": pk,
        "version": version_store[key],              # SCD2 version
        "event_ts": now_ts(),
        "ingestion_ts": now_ts()
    }

    if op_type == "INSERT":
        event["after"] = new_data

    elif op_type == "UPDATE":
        event["changes"] = changed_fields

    elif op_type == "DELETE":
        event["before"] = pk

    print(json.dumps(event))

# ------------------------------------------------------------------------------

# -------------------------
# CDC LOGIC PER ENTITY
# -------------------------

def process_customer(cust_id):
    global customer_store

    op = random.choices(["INSERT", "UPDATE", "DELETE"], [0.4, 0.5, 0.1])[0]

    # INSERT
    if op == "INSERT" or cust_id not in customer_store:
        data = gen_customer_base(cust_id)
        customer_store[cust_id] = data
        emit_event("customer", "INSERT", cust_id, new_data=data)
        return

    # DELETE
    if op == "DELETE":
        emit_event("customer", "DELETE", cust_id)
        customer_store.pop(cust_id, None)
        return

    # UPDATE – only change subset of fields (CDC)
    existing = customer_store[cust_id]
    fields_to_change = random.sample(list(existing.keys()),
                                     k=random.randint(1,2))

    changes = {}
    for f in fields_to_change:
        if f == "branch":
            new_val = random.choice(branches)
        else:
            new_val = fake.word()

        changes[f] = new_val
        existing[f] = new_val

    emit_event("customer", "UPDATE", cust_id, changed_fields=changes)


def process_account(customer_id):
    global account_store

    # Generate 1–3 accounts per customer
    for i in range(random.randint(1,3)):
        key = f"{customer_id}:{i}"
        op = random.choices(["INSERT","UPDATE","DELETE"], [0.5,0.4,0.1])[0]

        # INSERT
        if op == "INSERT" or key not in account_store:
            data = gen_account_base(customer_id, i)
            account_store[key] = data
            emit_event("account", "INSERT", key, new_data=data)
            continue

        # DELETE
        if op == "DELETE":
            emit_event("account", "DELETE", key)
            account_store.pop(key, None)
            continue

        # UPDATE
        existing = account_store[key]

        change_field = random.choice(["balance","currency"])
        new_val = round(random.uniform(500,500000),2) if change_field=="balance" else random.choice(currencies)

        existing[change_field] = new_val
        emit_event("account", "UPDATE", key, changed_fields={change_field: new_val})


def process_cards(account_key):
    global card_store

    # 0–2 cards per account
    for idx in range(random.randint(0,2)):
        key = f"{account_key}:card:{idx}"

        op = random.choices(["INSERT","UPDATE","DELETE"], [0.5,0.4,0.1])[0]

        # INSERT
        if op == "INSERT" or key not in card_store:
            acc_id = account_key.split(":")[0]
            data = gen_card_base(acc_id, idx)
            card_store[key] = data
            emit_event("card", "INSERT", key, new_data=data)
            continue

        # DELETE
        if op == "DELETE":
            emit_event("card", "DELETE", key)
            card_store.pop(key, None)
            continue

        # UPDATE
        existing = card_store[key]
        new_limit = round(random.uniform(20000,500000),2)
        existing["limit"] = new_limit

        emit_event("card", "UPDATE", key, changed_fields={"limit": new_limit})


def process_transactions(account_key):
    global transaction_store

    acc_id = account_key.split(":")[0]

    # Random 1–4 transactions generated for CDC
    for serial in range(random.randint(1,4)):
        txn_id = f"{acc_id}:{serial}"

        op = random.choices(["INSERT","UPDATE","DELETE"], [0.7,0.2,0.1])[0]

        # INSERT
        if op == "INSERT" or txn_id not in transaction_store:
            data = gen_txn_base(acc_id, serial)
            transaction_store[txn_id] = data
            emit_event("transaction", "INSERT", txn_id, new_data=data)
            continue

        # DELETE
        if op == "DELETE":
            emit_event("transaction", "DELETE", txn_id)
            transaction_store.pop(txn_id, None)
            continue

        # UPDATE (only status or amount changes)
        existing = transaction_store[txn_id]
        new_status = random.choice(["SUCCESS","FAILED","PENDING"])
        new_amount = round(random.uniform(50, 90000),2)

        changes = {
            "status": new_status,
            "amount": new_amount
        }

        existing.update(changes)
        emit_event("transaction", "UPDATE", txn_id, changed_fields=changes)

# ------------------------------------------------------------------------------

# MAIN STREAM LOOP
# ------------------------------------------------------------------------------

def stream():
    print("🔥 CDC + SCD2 Banking Stream Started...")

    while True:

        # Simulate delay (late arrival)
        time.sleep(random.randint(*chaos["late_arrival_ms"]) / 1000)

        # Burst events
        batch = 1
        if random.random() < chaos["burst_probability"]:
            batch = random.randint(*chaos["burst_range"])

        for _ in range(batch):

            cust_id = random.choice(customers)

            # CDC per entity
            process_customer(cust_id)
            process_account(cust_id)

            # For every account generated → handle cards & transactions
            for i in range(3):
                account_key = f"{cust_id}:{i}"
                if account_key in account_store:
                    process_cards(account_key)
                    process_transactions(account_key)


# ------------------------------------------------------------------------------

if __name__ == "__main__":
    stream()