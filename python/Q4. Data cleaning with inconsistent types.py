# Requirements:
# 1. Convert IDs into integers.
# 2. Convert amounts into floating-point numbers.
# 3. Remove commas from amounts.
# 4. Normalize status to uppercase.
# 5. Reject invalid amounts, negative amounts and invalid IDs.
# 6. Maintain separate lists for cleaned and rejected records.
# 7. Calculate total successful transaction amount.
# Bonus: Treat zero amounts as valid but flag them separately.

records = [
    {"id": "101", "amount": "1,200.50", "status": " success "},
    {"id": 102, "amount": 500, "status": "SUCCESS"},
    {"id": "103", "amount": None, "status": "failed"},
    {"id": "104", "amount": "invalid", "status": "SUCCESS"},
    {"id": "105", "amount": "-200", "status": "SUCCESS"},
    {"id": "106", "amount": "2,500", "status": " success"},
    {"id": "107", "amount": "0", "status": "FAILED"}
]
cleaned_records=[]
invalid_records=[]
total_succesfull_amount=0
for record in records:
    errors=[]
    amount=record["amount"]
    status=record["status"]
    zero_flag=False
    try:
        id=int(record["id"])
        if id<=0:
            errors.append("invalid_id")
    except:
        id=record["id"]
        errors.append("invalid_id")

    try:
        raw_amount=record["amount"]
        if raw_amount is None:
            raise ValueError("amount is missing")
        amount=float(str(raw_amount).replace(",",""))
        if amount <0:
            errors.append("negative amount")
    except:
        amount=record["amount"]
        errors.append("invalid_amount")
    
    status=record["status"].strip().upper()

    if errors:
        invalid_records.append({
            "record":record,
            "errors":errors
        }) 
    else:
        zero_amount= amount==0
        cleaned_records.append({
            "id":id,
            "amount":amount,
            "status":status,
            "zero_amount":zero_amount
        })
        if status=="SUCCESS":
            total_succesfull_amount+=amount
print("Cleaned:", cleaned_records)
print('\n'*2)
print("Rejected:", invalid_records)
print('\n'*2)
print("Total successful amount:", total_succesfull_amount)



# for record in records:
#     id=int(record["id"])
#     amount=str(record["amount"]).replace(",","")
#     status=(record["status"]).upper().strip()
#     try:
#         amount=float(amount)
#         if amount<0:
#                     raise ValueError
#         cleaned_records.append({"id":id,"amount":amount,"status":status})
#         total_succesfull_amount+=amount
#     except:
#         invalid_records.append({"id":id,"amount":amount,"status":status})

# print(cleaned_records,'\n',invalid_records,'\n',total_succesfull_amount)
    # if status== "SUCCESS" and isinstance(amount,str):
    #     total_succesfull_amount+=amount
    # print(total_succesfull_amount)
