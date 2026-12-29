
# Extension C: Delta Change Data Feed (CDF) Simulation

import copy

# Initial table state (Version 0)
table_v0 = [
    {"order_id": 101, "customer": "Pallavi", "amount": 500},
    {"order_id": 102, "customer": "Riya", "amount": 700}
]

print("VERSION 0 - INITIAL TABLE")
for row in table_v0:
    print(row)

# Version 1 changes:
# 1. Insert order 103
# 2. Update order 101 amount from 500 to 600
# 3. Delete order 102

table_v1 = copy.deepcopy(table_v0)

# Capture insert
inserted_record = {
    "order_id": 103,
    "customer": "Priya",
    "amount": 900
}
table_v1.append(inserted_record)

# Capture update preimage
old_record = next(row for row in table_v1 if row["order_id"] == 101)
update_preimage = copy.deepcopy(old_record)

# Apply update
old_record["amount"] = 600
update_postimage = copy.deepcopy(old_record)

# Capture delete
deleted_record = next(row for row in table_v1 if row["order_id"] == 102)
delete_record = copy.deepcopy(deleted_record)
table_v1.remove(deleted_record)

# Simulated CDF output
change_feed = [
    {
        "change_type": "insert",
        "order_id": 103,
        "customer": "Priya",
        "amount": 900
    },
    {
        "change_type": "update_preimage",
        "order_id": update_preimage["order_id"],
        "customer": update_preimage["customer"],
        "amount": update_preimage["amount"]
    },
    {
        "change_type": "update_postimage",
        "order_id": update_postimage["order_id"],
        "customer": update_postimage["customer"],
        "amount": update_postimage["amount"]
    },
    {
        "change_type": "delete",
        "order_id": delete_record["order_id"],
        "customer": delete_record["customer"],
        "amount": delete_record["amount"]
    }
]

print("\n========== CHANGE DATA FEED ==========")

for change in change_feed:
    print(change)

# Downstream processing: consume only insert and update_postimage
downstream_changes = [
    change for change in change_feed
    if change["change_type"] in ["insert", "update_postimage"]
]

print("\n========== DOWNSTREAM CHANGES ==========")

for change in downstream_changes:
    print(change)

# Validation
print("\n========== VALIDATION ==========")

insert_count = sum(
    1 for change in change_feed
    if change["change_type"] == "insert"
)

preimage_count = sum(
    1 for change in change_feed
    if change["change_type"] == "update_preimage"
)

postimage_count = sum(
    1 for change in change_feed
    if change["change_type"] == "update_postimage"
)

delete_count = sum(
    1 for change in change_feed
    if change["change_type"] == "delete"
)

print("Insert changes:", insert_count)
print("Update preimages:", preimage_count)
print("Update postimages:", postimage_count)
print("Delete changes:", delete_count)
print("Downstream changes:", len(downstream_changes))
print("Final table records:", len(table_v1))

assert insert_count == 1
assert preimage_count == 1
assert postimage_count == 1
assert delete_count == 1
assert len(downstream_changes) == 2
assert len(table_v1) == 2

assert next(
    row for row in table_v1 if row["order_id"] == 101
)["amount"] == 600

assert not any(row["order_id"] == 102 for row in table_v1)

print("\nVALIDATION PASSED")
print("Insert, update, and delete changes captured.")
print("Update preimage and postimage identified.")
print("Downstream changes filtered successfully.")
print("Final table state is correct.")
