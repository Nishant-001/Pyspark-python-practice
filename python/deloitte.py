import re

Sinput = ["InputColunmNeedToSBeplitInList"]

# soutput = re.findall(r'[A-Z][a-z]*', Sinput[0])

# print(soutput)
soutput=[]
prev=0
for i in range(0,len(Sinput[0])):
    if Sinput[0][i].isupper() and i>0:
        soutput.append(Sinput[0][prev:i])
        prev=i
soutput.append(Sinput[0][prev:i+1])
print(soutput)


