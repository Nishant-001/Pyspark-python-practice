# Requirements:
# 1. Keep only the latest record per customer.
# 2. If timestamps are equal, keep the record appearing last in the input.
# 3. Preserve the complete original dictionary.
# 4. Return the result sorted by customer_id.
# Expected output:
# [
#     {"customer_id": 1, "city": "Jaipur", ...},
#     {"customer_id": 2, "city": "Bangalore", ...},
#     {"customer_id": 3, "city": "Chennai", ...}
# ]

records = [
    {"customer_id": 1, "city": "Delhi", "updated_at": "2026-11-20 10:00"},
    {"customer_id": 2, "city": "Mumbai", "updated_at": "2026-11-20 11:00"},
    {"customer_id": 1, "city": "Pune", "updated_at": "2026-11-21 10:00"},
    {"customer_id": 3, "city": "Chennai", "updated_at": "2026-11-19 09:00"},
    {"customer_id": 2, "city": "Bangalore", "updated_at": "2026-11-22 12:00"},
    {"customer_id": 1, "city": "Jaipur", "updated_at": "2026-11-21 10:00"}
]
result = {}

for record in records:
    customer_id = record["customer_id"]

    if customer_id not in result:
        result[customer_id] = record

    elif record["updated_at"] >= result[customer_id]["updated_at"]:
        result[customer_id] = record

ans = sorted(result.values(), key=lambda x: x["customer_id"])

print(ans)


