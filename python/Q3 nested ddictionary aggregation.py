# Requirements:

# Create a nested dictionary containing:
# - Total successful transaction amount per user.
# - Total successful amount per category.
# - Successful transaction count.
# - Failed transaction count.
# - Average successful transaction amount.

# {
#     1: {
#         "total_amount": 700,
#         "category_wise": {
#             "Food": 600,
#             "Travel": 500
#         },
#         "success_count": 3,
#         "failed_count": 1,
#         "average_amount": 233.33
#     }
# }


transactions = [
    {"user_id": 1, "category": "Food", "amount": 200, "status": "SUCCESS"},
    {"user_id": 1, "category": "Travel", "amount": 500, "status": "SUCCESS"},
    {"user_id": 2, "category": "Food", "amount": 300, "status": "SUCCESS"},
    {"user_id": 1, "category": "Food", "amount": 100, "status": "FAILED"},
    {"user_id": 2, "category": "Travel", "amount": 700, "status": "SUCCESS"},
    {"user_id": 1, "category": "Food", "amount": 400, "status": "SUCCESS"},
    {"user_id": 2, "category": "Food", "amount": 200, "status": "SUCCESS"}
]
di = {}

for record in transactions:

    user_id = record["user_id"]
    category = record["category"]
    amount = record["amount"]
    status = record["status"]

    if user_id not in di:
        di[user_id] = {
            "total_amount": 0,
            "category_wise": {},
            "success_count": 0,
            "failed_count": 0,
            "average_amount": 0
        }

    if status == "SUCCESS":

        di[user_id]["total_amount"] += amount

        category_di = di[user_id]["category_wise"]
        category_di[category] = category_di.get(category, 0) + amount
        # di[user_id]["category_wise"][category] = di[user_id]["category_wise"].get(category, 0) + amount

        di[user_id]["success_count"] += 1

    elif status == "FAILED":

        di[user_id]["failed_count"] += 1


# Calculate average after aggregation
for user_id, data in di.items():

    if data["success_count"] > 0:
        data["average_amount"] = round(
            data["total_amount"] / data["success_count"], 2
        )

print(di)
