#Join orders to customers and order_items using the appropriate join type for each relationship. Use an antijoin to isolate orphaned order_items and write them to a separate output file. Add a derived column net_amount = total_amount × (1 − discount_pct / 100).

joined_df = orders_df.join(
    clean_customers_df, 
    on="customer_id", 
    how="left"
    )

#join order_items onto joined_df using order_id as the key. Use a left join to retain all orders, even those without matching order_items.
joined_df = joined_df.join(
    clean_order_items_df,
    on="order_id",
    how="left"
)

orphaned_order_items_df = clean_order_items_df.join(
    joined_df,
    on="order_id",
    how="left_anti" #antijoin is used to find rows in clean_order_items_df that do not have a match in joined_df based on the order_id column. This will give us all the order items that are "orphaned", meaning they do not have a corresponding order in the joined_df.
) 

#output the orphaned order items to a separate file. We will write it to a csv file in the output folder.
orphaned_order_items_df.write.csv(
    "output/orphaned_order_items.csv",
    header=True,
    mode="overwrite"
)

#adding a derived column net_amount = total_amount × (1 − discount_pct / 100). We will use the withColumn method to add the new column to the joined_df DataFrame.
joined_df = joined_df.withColumn(
    "net_amount",
    F.col("total_amount") * (1 - F.col("discount_pct") / 100)
)   


#this is a







