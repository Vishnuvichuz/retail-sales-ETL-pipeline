from pyspark.sql import SparkSession
from pyspark.sql import functions as F
spark=SparkSession.builder.appName("RetailSalesETL").getOrCreate()
from pyspark.sql.functions import col,when,year,month

df=spark.read.csv("../data/retail_sales_dataset.csv", header=True, inferSchema=True)



#Age group
df=df.withColumn('Age group', 
                    when(col('Age')<25,'Young')
                    .when(col('Age')<40,'Middle')
                    .when(col('Age')<60,'Senior')
                    .otherwise('older')
                 )


#Extract year
df=df.withColumn('Year',year(col('Date')))


#Extract month
df=df.withColumn('Month',month(col('Date')))

df.show()



#  Category sales summary
print('========CATEGORY SALES SUMMARY========')
category_sales=df.groupBy('Product Category').agg(
    F.sum("Total Amount").alias('total_sales'),
    F.sum('Quantity').alias('total_quantity'),
    F.sum('Transaction ID').alias('transaction_count')
)
category_sales.orderBy(col('total_sales').desc()).show()
