
# def lexicographicallyLargest(arr: list[int]) -> list[int]:
#     # code here
#     for i in range(0,len(arr)-1):
#         j=i
#         flag=False
#         while(j>=0 and arr[j]<arr[i+1] and (arr[j]+arr[j+1])%2==0):
#             j-=1
#             flag=True
#             print(arr,flag," ",j)
#         if flag:
#             element=arr.pop(i+1)
#             print(arr)
#             arr.insert(0 if j<0 else j+1,element)
#             print(arr,j,element)
            
#     return arr


arr=[2, -6, 8, 4, 10]

# print(lexicographicallyLargest(arr))

sum=0
res=float('-inf')
for i in arr:
    sum+=i
    res=max(sum,res)
    if(sum<0):
        sum=0
print(res)