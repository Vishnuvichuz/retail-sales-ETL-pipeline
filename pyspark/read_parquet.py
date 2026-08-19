from pyspark.sql import SparkSession

spark=SparkSession.builder.appName('ReadRetailParquet').getOrCreate()

df=spark.read.parquet('../output/retail_sales')
df.show()