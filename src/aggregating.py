##Using PySpark window functions (not groupBy alone), produce the following outputs:Customers ranked by lifetime net spend within each country.A 7-day rolling order count per customer (based on order_date).Each product category’s share of total revenue per calendar month.

from pyspark.sql import functions as F
from pyspark.sql.window import Window

#customers ranked by lifetime net spend within each country.
#one row per order 
base_df = joined_df.select(
    "order_id",
    "customer_id",
    "country",
    "net_amount"
).dropDuplicates(["order_id"]) #we drop duplicates based on order_id to ensure we have one row per order.

#we will use a window function to calculate the lifetime net spend for each customer within each country.
customer_spend_window = Window.partitionBy("country", "customer_id")

customer_lifetime_spend_df = base_df.withColumn(
    "lifetime_net_spend",
    F.sum("net_amount").over(customer_spend_window)
).select(
    "customer_id",
    "country",
    "lifetime_net_spend"
).dropDuplicates(["customer_id", "country"]) #we drop duplicates based on customer_id and country to get one row per customer per country.

#rank customers within each country
country_rank_window = Window.partitionBy(
    "country"
).orderBy(
    F.desc("lifetime_net_spend")
) #we order by lifetime_net_spend in descending order to rank customers from highest to lowest spend.

customers_ranked_df = customer_lifetime_spend_df.withColumn(
    "country_spend_rank",
    F.dense_rank().over(country_rank_window)
)

#7 day rolling order count per customer based on order_date
#we will use a window function to calculate the rolling order count for each customer based on order

base_df = joined_df.withColumn(
    "order_date",
    F.to_date(F.col("order_date"), "yyyy-MM-dd")
).select(
    "customer_id",
    "order_id",
    "order_date"
).dropDuplicates(["order_id"]) #we drop duplicates based on order_id to ensure we have one row per order.

rolling_window = Window.partitionBy("customer_id").orderBy("order_date").rangeBetween(-6, 0) #this defines a rolling window of 7 days (current day and previous 6 days) for each customer.

base_df = base_df.withColumn(
    "rolling_order_count",
    F.count("order_id").over(rolling_window)
)

#each product category’s share of total revenue per calendar month
category_revenue_df = joined_df.withColumn(
    "order_month",
    F.date_format(F.col("order_date"), "yyyy-MM")
)


monthly_revenue_window = Window.partitionBy("order_month")


category_revenue_df = category_revenue_df.withColumn(
    "category_monthly_revenue",
    F.sum("net_amount").over(monthly_revenue_window)
)

category_revenue_df = category_revenue_df.withColumn(
    "category_share_of_monthly_revenue",
    F.col("net_amount") / F.col("category_monthly_revenue")
)



