
from pyspark.sql import SparkSession
spark=SparkSession.builder.appName("RetailSalesETL").getOrCreate()
from pyspark.sql.functions import col

df=spark.read.csv("../data/retail_sales_dataset.csv", header=True, inferSchema=True)

print('Total rows :', df.count())

#REMOVE DUPLICATES
df=df.dropDuplicates()
print('======AFTER REMOVING DUPLICATES======')
print('Rows: ', df.count())

#REMOVE NULL ROWS
df=df.dropna()
print('======AFTER REMOVING NULL ROWS======')
print('Rows: ', df.count())

#REMOVE INVALID RECORDS
df=df.filter((col('Age')>0) & (col('Age')<=100) & (col('Quantity')>0) & (col('Price per Unit')>0) & (col('Total Amount')>0))
print('======AFTER REMOVING INVALID RECORDS======')
print('Rows : ',df.count())
