from datetime import datetime

data = [
    (1, "2026-01-15"),
    (2, "2026-02-20"),
    (3, "2026-03-10"),
    (4, "2026-04-25")
]

months = [
    "January", "February", "March", "April",
    "May", "June", "July", "August",
    "September", "October", "November", "December"
]

month_dict = {i: month for i, month in enumerate(months, start=1)}

result = []

for id, date in data:
    month_number = datetime.strptime(date, "%Y-%m-%d").month
    month_name = month_dict[month_number]

    result.append((id, date, month_name))

print(result)