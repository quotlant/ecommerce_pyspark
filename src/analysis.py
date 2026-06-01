#Join the returns table to your enriched orders. Compute the return rate (returns / orders) per category and per customer_tier. Identify the top 10 customers by total refund amount. Add a boolean column refund_exceeds_order to flag returns where refund_amount > net_amount.

return_enriched_df = joined_df.join(
    clean_returns_df,
    on="order_id",
    how="left"
)

return_enriched_df = return_enriched_df.withColumn(
    "refund_exceeds_order",
    F.col("refund_amount") > F.col("net_amount")
)

return_enriched_df = return_enriched_df.withColumn(
    "is_returned",
    F.col("return_id").isNotNull()
)

category_return_rate_df = return_enriched_df.groupBy("category").agg(
    F.count("order_id").alias("total_orders"),
    F.sum(
        F.when(F.col("is_returned"), 1).otherwise(0)
    ).alias("returned_orders")
)

category_return_rate_df = category_return_rate_df.withColumn(
    "return_rate",
    F.col("returned_orders") / F.col("total_orders")
)

customer_tier_return_rate_df = return_enriched_df.groupBy("customer_tier").agg(
    F.count("order_id").alias("total_orders"),
    F.sum(
        F.when(F.col("is_returned"), 1).otherwise(0)
    ).alias("returned_orders")
) #.agg() is used to perform aggregation operations on the grouped data. In this case, we are counting the total number of orders and summing the number of returned orders for each customer tier.

customer_tier_return_rate_df = customer_tier_return_rate_df.withColumn(
    "return_rate",
    F.col("returned_orders") / F.col("total_orders")
)

customers_refunds_df = return_enriched_df.groupBy("customer_id").agg(
    F.sum("refund_amount").alias("total_refund_amount")
)

top_10_customers_refunds_df = customers_refunds_df.orderBy(
    F.desc("total_refund_amount")
).limit(10)