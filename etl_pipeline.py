import psycopg2
import psycopg2.extras

# =====================================
# DATABASE CONNECTION
# =====================================

conn = psycopg2.connect(
    host="localhost",
    port=5432,
    dbname="etl_db",
    user="postgres",
    password="root"
)

cursor = conn.cursor(
    cursor_factory=psycopg2.extras.DictCursor
)

print("\n========== ETL PIPELINE STARTED ==========\n")

# =====================================
# EXTRACT
# =====================================

cursor.execute("""
SELECT *
FROM orders_db.orders
WHERE status = 'completed'
""")

orders = cursor.fetchall()

cursor.execute("""
SELECT *
FROM products_db.products
""")

products = {
    row["product_id"]: row
    for row in cursor.fetchall()
}

# Logging Counters
orders_extracted = len(orders)
products_extracted = len(products)
rows_skipped = 0

# =====================================
# TRANSFORM
# =====================================

transformed = []

for order in orders:

    product = products.get(
        order["product_id"]
    )

    # Skip unmatched products
    if not product:
        rows_skipped += 1
        continue

    total_amount = (
        order["quantity"]
        * product["unit_price"]
    )

    order_month = (
        order["order_date"]
        .strftime("%Y-%m")
    )

    transformed.append(
        (
            order["order_id"],
            order["customer_name"],
            product["product_name"],
            product["category"],
            order["quantity"],
            product["unit_price"],
            total_amount,
            order["order_date"],
            order_month,
            order["status"]
        )
    )

rows_loaded = len(transformed)

# =====================================
# AGGREGATION
# =====================================

customer_summary = {}

for row in transformed:

    customer_name = row[1]
    total_amount = float(row[6])

    if customer_name not in customer_summary:

        customer_summary[customer_name] = {
            "total_spend": 0,
            "order_count": 0
        }

    customer_summary[customer_name]["total_spend"] += total_amount

    customer_summary[customer_name]["order_count"] += 1

customer_totals_rows = []

for customer, values in customer_summary.items():

    customer_totals_rows.append(
        (
            customer,
            values["total_spend"],
            values["order_count"]
        )
    )



# =====================================
# LOAD
# =====================================

insert_query = """
INSERT INTO analytics_db.sales_summary
(
    order_id,
    customer_name,
    product_name,
    category,
    quantity,
    unit_price,
    total_amount,
    order_date,
    order_month,
    status
)
VALUES
(
    %s,%s,%s,%s,%s,
    %s,%s,%s,%s,%s
)
ON CONFLICT (order_id)
DO NOTHING
"""

cursor.executemany(
    insert_query,
    transformed
)

# conn.commit()

customer_totals_query = """
INSERT INTO analytics_db.customer_totals
(
    customer_name,
    total_spend,
    order_count
)
VALUES
(
    %s,%s,%s
)
ON CONFLICT (customer_name)
DO UPDATE SET
    total_spend = EXCLUDED.total_spend,
    order_count = EXCLUDED.order_count
"""

cursor.executemany(
    customer_totals_query,
    customer_totals_rows
)

conn.commit()
# =====================================
# LOGGING SUMMARY
# =====================================

print("========== ETL SUMMARY ==========\n")

print(f"Orders Extracted   : {orders_extracted}")
print(f"Products Extracted : {products_extracted}")
print(f"Rows Skipped       : {rows_skipped}")
print(f"Rows Transformed   : {rows_loaded}")

print(f"Customer Aggregates: {len(customer_totals_rows)}")

print("\nLoad Completed Successfully")

print("\n=================================")

# =====================================
# CLOSE CONNECTION
# =====================================

cursor.close()
conn.close()


