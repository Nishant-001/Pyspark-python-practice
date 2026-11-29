#     """Q19. Group anagrams together. Return list of groups; sort each group
#     alphabetically AND sort the groups by their first word.
#     group_anagrams(["eat", "tea", "tan", "ate", "nat", "bat"])
#         -> [["ate", "eat", "tea"], ["bat"], ["nat", "tan"]]
#     """

def group_anagrams(words):
    di={}
    for word in words:
        # print((str(word.lower())))
        key="".join(sorted(str(word.lower())))
        di.setdefault(key, []).append(word)
    ans=[]
    for key,values in di.items():
        ans.append(sorted(values))
    ans=sorted(ans)
    print(ans)




def anagrams_2(words):
    di={}
    for word in words:
        key="".join(sorted(word.lower()))
        di.setdefault(key,[]).append(word)
    li=[]
    for key,values in di.items():
        li.append(sorted(values))
    ans=sorted(li)
    print(li)



anagrams_2(["eat", "tea", "tan", "ate", "nat", "bat"])
group_anagrams(["eat", "tea", "tan", "ate", "nat", "bat"])