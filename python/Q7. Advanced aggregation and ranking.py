
sales = [
    {"region": "North", "product": "A", "sales": 1000},
    {"region": "North", "product": "B", "sales": 1500},
    {"region": "North", "product": "A", "sales": 2000},
    {"region": "South", "product": "A", "sales": 3000},
    {"region": "South", "product": "B", "sales": 1000},
    {"region": "South", "product": "C", "sales": 500},
    {"region": "North", "product": "C", "sales": 2500}
]

result = {}

# Step 1: Aggregate sales
for sale in sales:

    region = sale["region"]
    product = sale["product"]

    result.setdefault(region, {
        "total_sales": 0,
        "products": {}
    })

    result[region]["total_sales"] += sale["sales"]

    result[region]["products"].setdefault(product, {
        "sales": 0,
        "percentage": 0,
        "rank": 0
    })

    result[region]["products"][product]["sales"] += sale["sales"]


# Step 2: Calculate percentages and ranks
for region, region_data in result.items():

    total = region_data["total_sales"]
    products = region_data["products"]

    for product, details in products.items():
        details["percentage"] = round(
            details["sales"] / total * 100, 2
        )

    # Sort products by sales descending
    sorted_products = sorted(
        products.items(),
        key=lambda x: x[1]["sales"],
        reverse=True
    )

    # Assign SQL RANK() equivalent
    rank = 0
    previous_sales = None

    for i, (product, details) in enumerate(
        sorted_products, start=1
    ):

        if details["sales"] != previous_sales:
            rank = i

        details["rank"] = rank
        previous_sales = details["sales"]

    # Highest-selling product(s), including ties
    highest_sales = sorted_products[0][1]["sales"]

    region_data["highest_selling_products"] = [
        product
        for product, details in sorted_products
        if details["sales"] == highest_sales
    ]

print(result)
