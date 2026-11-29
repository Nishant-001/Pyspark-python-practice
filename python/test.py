from collections import Counter

text = "spark python spark dbt python spark"
counts = Counter(text.split())

print(counts)