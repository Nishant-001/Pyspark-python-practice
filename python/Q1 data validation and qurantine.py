# Requirements:
# 1. Validate that id is a positive integer.
# 2. Name must be a non-empty string.
# 3. Age must be an integer between 18 and 100.
# 4. Salary must be a positive numeric value.
# 5. Valid records should go into clean_records.
# 6. Invalid records should go into quarantine_records.
# 7. For each quarantined record, store the reasons for rejection.

records = [
    {"id": 101, "name": " Alice ", "age": 25, "salary": 50000},
    {"id": 102, "name": "Bob", "age": -5, "salary": 60000},
    {"id": 103, "name": "Charlie", "age": 30, "salary": None},
    {"id": 104, "name": "", "age": 28, "salary": 45000},
    {"id": 105, "name": "David", "age": 35, "salary": 70000},
    {"id": 106, "name": "Eva", "age": "twenty", "salary": 55000},
    {"id": 107, "name": "Frank", "age": 40, "salary": -1000},
    {"id": 108, "name": " Alice ", "age": 25, "salary": 50000}
]

clean_records = []
quarantine_records = []

for record in records:

    errors = []

    record_id = record["id"]
    name = record["name"]
    age = record["age"]
    salary = record["salary"]

    # Validate ID
    if type(record_id) is not int or record_id <= 0:
        errors.append("invalid_id")

    # Validate name
    if not isinstance(name, str) or not name.strip():
        errors.append("invalid_name")

    # Validate age
    if type(age) is not int or not 18 <= age <= 100:
        errors.append("invalid_age")

    # Validate salary
    if (
        isinstance(salary, bool)
        or not isinstance(salary, (int, float))
        or salary <= 0
    ):
        errors.append("invalid_salary")

    if errors:
        quarantine_records.append({
            "record": record,
            "errors": errors
        })
    else:
        clean_records.append({
            **record,
            "name": name.strip()
        })

print("Clean records:", clean_records)
print("Quarantine records:", quarantine_records)