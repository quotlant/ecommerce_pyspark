#load all csvs(customers, order_items,orders, returns) with explicit schema. do not use inferschema=TRUE and cast each column to its correct data type 
from pyspark.sql import SparkSession 
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, DateType #importing necessary libraries to define the schema for the csv files. schema is  defined as per the data types of the columns in the csv files.
from pyspark.sql import functions as F





# Define the schema for customers.csv customer_id,signup_date,country,customer_tier,email structype is used to define the structure of the data in the csv file. 
#Cast each column to its correct data type. Rows that cannot be cast must be collected into a separate ‘rejected’ DataFrame and logged — not silently dropped.
customers_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("signup_date", StringType(), True),
    StructField("country", StringType(), True),
    StructField("customer_tier", StringType(), True),
    StructField("email", StringType(), True)
])

order_items_schema = StructType([
    StructField("item_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("product_id", StringType(), True),
    StructField("quantity", StringType(), True),
    StructField("unit_price", StringType(), True),
    StructField("category", StringType(), True)
])

# Define the schema for orders.csv order_id,customer_id,order_date,status,total_amount,discount_pct
orders_schema = StructType([
    StructField("order_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("order_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("total_amount", StringType(), True),
    StructField("discount_pct", StringType(), True)
])

# Define the schema for returns.csv return_id,order_id,return_date,reason,refund_amount
returns_schema = StructType([
    StructField("return_id", StringType(), True),
    StructField("order_id", StringType(), True),
    StructField("return_date", StringType(), True),
    StructField("reason", StringType(), True),
    StructField("refund_amount", StringType(), True)
])

#read the csv files. all files are in data folder. 
customers_raw_data = spark.read.option("header",True).schema(customers_schema).csv("data/customers.csv")
order_items_raw_data = spark.read.option("header", True).schema(order_items_schema).csv("data/order_items.csv")
orders_raw_data = spark.read.option("header", True).schema(orders_schema).csv("data/orders.csv")
returns_raw_data = spark.read.option("header", True).schema(returns_schema).csv("data/returns.csv")




#cast each column to its correct data type. Rows that cannot be cast must be collected into a separate ‘rejected’ DataFrame and logged — not silently dropped.
def cast_columns(df,schema):
    for field in schema.fields: #field is an instance of StructField class which is used to define the structure of the data in the csv file. 
        df = df.withColumn(
            field.name, 
            F.col(field.name).cast(field.dataType)
            ) #cast each column to its correct data type. field.name is the name of the column and field.dataType is the data type of the column. F.col is used to select the column from the DataFrame and cast it to the correct data type.
    return df

#customers
customers_check = (
    customers_raw_data
    .withColumn("customer_id_int", F.col("customer_id").cast("int"))
    .withColumn("signup_date_date", F.col("signup_date").cast("date"))
)

customers_bad = (
    F.col("customer_id").isNotNull() & F.col("customer_id_int").isNull() |
    F.col("signup_date").isNotNull() & F.col("signup_date_date").isNull()
) #check for the rows that cannot be cast to the correct data type. if customer_id is not null and customer_id_int is null or signup_date is not null and signup_date_date is null then the row is considered as bad row and will be collected into the rejected_customers_df DataFrame.

rejected_customers_df = customers_check
.filter(customers_bad)
.select("customer_id", "signup_date", "country", "customer_tier", "email")
.withColumn("error_reason", F.lit("invalid customer data"))
#select the columns that are in the customers.csv file and collect the bad rows into the rejected_customers_df DataFrame.

clean_customers_df = (
    customers_check
    .filter(~customers_bad)
    .select(
        F.col("customer_id_int").alias("customer_id"),
        F.col("signup_date_date").alias("signup_date"),
        "country",
        "customer_tier",
        "email"
    )
)

#order_items
order_items_check = (
    order_items_raw_data
    .withColumn("quantity_int", F.col("quantity").cast("int"))
    .withColumn("unit_price_double", F.col("unit_price").cast("double"))
)

order_items_bad = (
    F.col("quantity").isNotNull() & F.col("quantity_int").isNull() |
    F.col("unit_price").isNotNull() & F.col("unit_price_double").isNull()
)  

rejected_order_items_df = order_items_check
.filter(order_items_bad)
.select("item_id", "order_id", "product_id", "quantity", "unit_price", "category")
.withColumn("error_reason", F.lit("invalid order item data"))   

clean_order_items_df = (
    order_items_check
    .filter(~order_items_bad)
    .select(
        "item_id",
        "order_id",
        "product_id",
        F.col("quantity_int").alias("quantity"),
        F.col("unit_price_double").alias("unit_price"),
        "category"
    )
)

#orders

orders_check = (

    orders_raw_data

    .withColumn("order_id_int", F.col("order_id").cast("int"))

    .withColumn("customer_id_int", F.col("customer_id").cast("int"))

    .withColumn("order_date_dt", F.to_date("order_date", "yyyy-MM-dd"))

    .withColumn("total_amount_dbl", F.col("total_amount").cast("double"))

    .withColumn("discount_pct_dbl", F.col("discount_pct").cast("double"))

)

orders_bad = (

    (F.col("order_id").isNotNull() & F.col("order_id_int").isNull()) |

    (F.col("customer_id").isNotNull() & F.col("customer_id_int").isNull()) |

    (F.col("order_date").isNotNull() & F.col("order_date_dt").isNull()) |

    (F.col("total_amount").isNotNull() & F.col("total_amount_dbl").isNull()) |

    (F.col("discount_pct").isNotNull() & F.col("discount_pct_dbl").isNull())

)

rejected_orders_df = (

    orders_check

    .filter(orders_bad)

    .select("order_id", "customer_id", "order_date", "status", "total_amount", "discount_pct")

    .withColumn("error", F.lit("Invalid order data"))

)

clean_orders_df = (

    orders_check

    .filter(~orders_bad)

    .select(

        F.col("order_id_int").alias("order_id"),

        F.col("customer_id_int").alias("customer_id"),

        F.col("order_date_dt").alias("order_date"),

        "status",

        F.col("total_amount_dbl").alias("total_amount"),

        F.col("discount_pct_dbl").alias("discount_pct")

    )

)

#returns
returns_check
returns_check = (

    returns_raw_data

    .withColumn("return_id_int", F.col("return_id").cast("int"))

    .withColumn("order_id_int", F.col("order_id").cast("int"))

    .withColumn("return_date_dt", F.to_date("return_date", "yyyy-MM-dd"))

    .withColumn("refund_amount_dbl", F.col("refund_amount").cast("double"))
ß
)

returns_bad = (

    (F.col("return_id").isNotNull() & F.col("return_id_int").isNull()) |

    (F.col("order_id").isNotNull() & F.col("order_id_int").isNull()) |

    (F.col("return_date").isNotNull() & F.col("return_date_dt").isNull()) |

    (F.col("refund_amount").isNotNull() & F.col("refund_amount_dbl").isNull())

)

rejected_returns_df = (

    returns_check

    .filter(returns_bad)

    .select("return_id", "order_id", "return_date", "reason", "refund_amount")

    .withColumn("error", F.lit("Invalid return data"))

)

clean_returns_df = (

    returns_check

    .filter(~returns_bad)

    .select(

        F.col("return_id_int").alias("return_id"),

        F.col("order_id_int").alias("order_id"),

        F.col("return_date_dt").alias("return_date"),

        "reason",

        F.col("refund_amount_dbl").alias("refund_amount")

    )

)              