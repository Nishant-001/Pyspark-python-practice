# You receive customer information from three different systems.
# Requirements:
# 1. Perform a full outer join using id.
# 2. Merge all attributes for matching IDs.
# 3. Preserve customers appearing in only one source.
# 4. Identify missing attributes.
# 5. Add a field called data_quality_status.
# Expected output:
# [
#     {
#         "id": 1,
#         "name": "Alice",
#         "city": "Delhi",
#         "salary": 50000,
#         "department": "IT",
#         "data_quality_status": "COMPLETE"
#     },
#     {
#         "id": 2,
#         "name": "Bob",
#         "city": "Mumbai",
#         "salary": 60000,
#         "department": None,
#         "data_quality_status": "INCOMPLETE"
#     }
# ]

source_a = [
    {"id": 1, "name": "Alice", "city": "Delhi"},
    {"id": 2, "name": "Bob", "city": "Mumbai"},
    {"id": 3, "name": "Charlie", "city": "Pune"}
]

source_b = [
    {"id": 1, "salary": 50000},
    {"id": 2, "salary": 60000},
    {"id": 4, "salary": 70000}
]

source_c = [
    {"id": 1, "department": "IT"},
    {"id": 3, "department": "Finance"},
    {"id": 4, "department": "HR"}
]
sample={
    "id": None,
    "name": None,
    "city": None,
    "salary": None,
    "department": None,
    "data_quality_status": None
}
result = {}
required_fields = ["name", "city", "salary", "department"]

# Process source A
for record in source_a:
    result[record["id"]] = {
        "id": record["id"],
        "name": record["name"],
        "city": record["city"],
        "salary": None,
        "department": None
    }

# Process source B
for record in source_b:
    result.setdefault(record["id"], {
        "id": record["id"],
        "name": None,
        "city": None,
        "salary": None,
        "department": None
    })

    result[record["id"]]["salary"] = record["salary"]

# Process source C
for record in source_c:
    result.setdefault(record["id"], {
        "id": record["id"],
        "name": None,
        "city": None,
        "salary": None,
        "department": None
    })

    result[record["id"]]["department"] = record["department"]


# Data quality validation
final_result = []

for record in result.values():

    missing_attributes = [
        field for field in required_fields
        if record[field] is None
    ]

    record["data_quality_status"] = (
        "INCOMPLETE" if missing_attributes else "COMPLETE"
    )

    record["missing_attributes"] = missing_attributes

    final_result.append(record)

final_result.sort(key=lambda x: x["id"])

print(final_result)


# result=[]
# seen=set()
# for record in source_a:
#     if record['id'] not in seen:
#         result.append({
#             "id": record["id"],
#             "name": record["name"],
#             "city": record["city"],
#             "salary": None,
#             "department": None,
#             "data_quality_status": None
#         })
#         seen.add(record["id"])
# for record in source_b:
#     if record['id'] not in seen:
#         result.append({
#             "id": record["id"],
#             "name": None,
#             "city": None,
#             "salary": record["salary"],
#             "department": None,
#             "data_quality_status": None
#         })
#         seen.add(record["id"])
#     else:
#         old_record=next(x for x in result if x["id"]==record["id"])
#         old_record["salary"]=record["salary"]
#         # print(old_record)
# for record in source_c:
#     if record['id'] not in seen:
#         result.append({
#             "id": record["id"],
#             "name": None,
#             "city": None,
#             "salary": None,
#             "department": record["department"],
#             "data_quality_status": None
#         })
#         seen.add(record["id"])
#     else:
#         old_record=next(x for x in result if x["id"]==record["id"])
#         old_record["department"]=record["department"]

# for record in result:
#     if record["name"] is None or record["city"] is None or record["salary"] is None or record["department"] is None:
#         record["data_quality_status"]="INCOMPLETE"
#     else:
#         record["data_quality_status"]="COMPLETE"
# print(result)













# #     data_quality_status="COMPLETE"
# #     salary=[x["salary"] for x in source_b if x["id"]==record["id"]]
# #     if salary:
# #         record["salary"]=salary
# #     else:
# #         record["salary"]=None
# #         data_quality_status="INCOMPLETE"

# #     # print(record["salary"])
# #     department=[x["department"] for x in source_c if x["id"]==record["id"]]
# #     if department:
# #         record["department"]=department
# #     else:
# #         record["department"]=None
# #         data_quality_status="INCOMPLETE"
# #     record["data_quality_status"]=data_quality_status

# # print(source_a)