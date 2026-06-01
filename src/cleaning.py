##Apply the following cleaning steps in sequence: Remove exact duplicate rows using dropDuplicates(), Normalise all date columns to ISO format (YYYY-MM-DD), Standardise customer_tier to lowercase. Drop rows where order_id or customer_id is NULL. Add a boolean column is_negative_amount to flag (not drop) orders with total_amount < 0.≈

#removing duplicate rows with dropDuplicates()
clean_customers_df = clean_customers_df.dropDuplicates()
clean_orders_df = clean_orders_df.dropDuplicates()
clean_order_items_df = clean_order_items_df.dropDuplicates()
clean_returns_df = clean_returns_df.dropDuplicates()   

#normalising date columns to ISO format (YYYY-MM-DD).
#former code: clean_customers_df = clean_customers_df.withColumn("signup_date", F.to_date("signup_date", "yyyy-MM-dd"))

# Converting date columns to Spark date type
clean_customers_df = clean_customers_df.withColumn(
    "signup_date",
    F.to_date(F.col("signup_date"), "yyyy-MM-dd")
)

clean_orders_df = clean_orders_df.withColumn(
    "order_date",
    F.to_date(F.col("order_date"), "yyyy-MM-dd")
)

clean_returns_df = clean_returns_df.withColumn(
    "return_date",
    F.to_date(F.col("return_date"), "yyyy-MM-dd")
)
#standardising customer_tier to lowercase.
clean_customers_df = clean_customers_df.withColumn("customer_tier", F.lower(F.col("customer_tier")))

#Drop rows where order_id or customer_id is NULL.

clean_orders_df = clean_orders_df.dropna(
    subset=["order_id", "customer_id"]
)

#Add a boolean column is_negative_amount to flag (not drop) orders with total_amount < 0.
clean_orders_df = clean_orders_df.withColumn(
    "is_negative_amount",
    F.col("total_amount") < 0
) #this will create a new column called is_negative_amount that contains True for orders where total_amount is less than 0, and False otherwise.

#After these cleaning steps, the clean_customers_df, clean_orders_df, clean_order_items_df, and clean_returns_df DataFrames will be free of duplicates, have consistent date formats, standardized customer tiers, no rows with NULL order_id or customer_id, and a new column indicating negative total amounts in orders.
