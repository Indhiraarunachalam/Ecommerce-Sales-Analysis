import os

print(os.path.exists("D:/Amazon_BigData_Project/dataset/amazon_sales_2025_INR.csv"))
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-11.0.30.7-hotspot"
os.environ["SPARK_HOME"] = r"C:\spark-3.5.8-bin-hadoop3"
os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["PATH"] += r";C:\Program Files\Eclipse Adoptium\jdk-11.0.30.7-hotspot\bin"
os.environ["PATH"] += r";C:\spark-3.5.8-bin-hadoop3\bin"
os.environ["PATH"] += r";C:\hadoop\bin"

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, month, year, sum, avg, count, desc

# Create Spark session
spark = SparkSession.builder.appName("EcommerceBigDataProject").getOrCreate()

df = spark.read.csv("D:/Amazon_BigData_Project/dataset/amazon_sales_2025_INR.csv", header=True, inferSchema=True)

# Show data
df.show(5)


# 1. Monthly Sales Analysis
monthly_sales = df.withColumn("month", month("Date")) \
    .groupBy("month") \
    .agg(sum("Total_Sales_INR").alias("total_sales")) \
    .orderBy("month")

monthly_sales.show()

# 2. Top Selling Products
top_products = df.groupBy("Product_Name") \
    .agg(sum("Quantity").alias("total_units_sold")) \
    .orderBy(desc("total_units_sold"))

top_products.show(10)


# 3. Revenue by Category

category_revenue = df.groupBy("Product_Category") \
    .agg(sum("Total_Sales_INR").alias("total_revenue")) \
    .orderBy(desc("total_revenue"))

category_revenue.show()


# 4. State-wise Sales
state_sales = df.groupBy("State") \
    .agg(sum("Total_Sales_INR").alias("state_revenue")) \
    .orderBy(desc("state_revenue"))

state_sales.show()


# 5. Payment Method Analysis
payment_analysis = df.groupBy("Payment_Method") \
    .agg(count("Order_ID").alias("total_orders")) \
    .orderBy(desc("total_orders"))

payment_analysis.show()


# 6. Delivery Status Analysis
delivery_status = df.groupBy("Delivery_Status") \
    .agg(count("Order_ID").alias("count")) \
    .orderBy(desc("count"))

delivery_status.show()


# 7. Average Rating per Category
rating_analysis = df.groupBy("Product_Category") \
    .agg(avg("Review_Rating").alias("avg_rating")) \
    .orderBy(desc("avg_rating"))

rating_analysis.show()


# 8. Window Analysis 
from pyspark.sql.window import Window
from pyspark.sql.functions import rank

windowSpec = Window.partitionBy("Product_Category").orderBy(desc("Total_Sales_INR"))

ranked_products = df.withColumn("rank", rank().over(windowSpec))

ranked_products.show()


# 9.Annual Rvenue
from pyspark.sql.functions import year

annual_revenue = df.withColumn("year", year("Date")) \
    .groupBy("year") \
    .agg(sum("Total_Sales_INR").alias("annual_revenue")) \
    .orderBy("year")

annual_revenue.show()



# Save Outputs (for Power BI)

monthly_sales.toPandas().to_csv("monthly_sales.csv", index=False)
top_products.toPandas().to_csv("top_products.csv", index=False)
category_revenue.toPandas().to_csv("category_revenue.csv", index=False)
state_sales.toPandas().to_csv("state_sales.csv", index=False)
payment_analysis.toPandas().to_csv("payment_analysis.csv", index=False)
delivery_status.toPandas().to_csv("delivery_status.csv", index=False)
rating_analysis.toPandas().to_csv("rating_analysis.csv", index=False)
ranked_products.toPandas().to_csv("ranked_products.csv", index=False)
annual_revenue.toPandas().to_csv("annual_revenue.csv", index=False)

print("Starting Spark...")

spark = SparkSession.builder.appName("EcommerceBigDataProject").getOrCreate()

print("Spark Started...")

df = spark.read.csv("D:/Amazon_BigData_Project/dataset/amazon_sales_2025_INR.csv", header=True, inferSchema=True)

print("Data Loaded...")

df.show(5)