from pyspark.sql import SparkSession
spark=SparkSession.builder.appName("RetailSalesETL").getOrCreate()
from pyspark.sql.functions import col,sum

df=spark.read.csv("../data/retail_sales_dataset.csv", header=True, inferSchema=True)

#check null values
null_values=df.select([sum(col(c).isNull().cast('int')).alias(c) for c in df.columns]).show()

#Duplicate rows
print("======DUPLICATE ROWS======")
duplicate_values=df.count()-df.dropDuplicates().count()
print('Duplicate rows : ',duplicate_values)

#Invalid price
print("======INVALID PRICE======")
invalid_price=df.filter(col("Price per Unit")<=0)
print('The invalid price :',invalid_price)
