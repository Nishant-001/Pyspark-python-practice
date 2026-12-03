data=[
{"name": "John", "dept": "IT", "salary": 50000},
{"name": "Alice", "dept": "HR", "salary": 60000},
{"name": "Bob", "dept": "IT", "salary": 70000},
{"name": "David", "dept": "HR", "salary": 40000},
{"name": "Mike", "dept": "Finance", "salary": 80000}
]
res={}
for item in data:
    dept=item["dept"]
    salary=item["salary"]
    curr=res.setdefault(dept,{"count":0,"total_salary":0})
    curr["total_salary"]+=salary
    curr["count"]+=1

print(res)
for key in res:
    value=res[key]
    res[key]=value["total_salary"]/value["count"]
    print(key)

print (res)

for item in data:
    res.setdefault(item["dept"],[]).append(item["salary"])

print(res)

for key in res:
    res[key]=sum(res[key])/len(res[key])
print(res)
