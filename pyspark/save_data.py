from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col,when,year,month
spark=SparkSession.builder.appName("RetailSalesETL").getOrCreate()




#==================READ DATA======================
df=spark.read.csv("../data/retail_sales_dataset.csv", header=True, inferSchema=True)



#==================CLEAN DATA======================
df=df.dropDuplicates()
df=df.dropna()

df=df.filter(
    (F.col('Age')>0) &
    (F.col('Age')<=100) &
    (F.col('Quantity')>0) &
    (F.col('Price per Unit')>0) &
    (F.col('Total Amount')>0)
)



#==================TRANSFORM DATA======================
df=df.withColumn('Age group',
                when(col('Age')<18, 'Adult')
                .when(col('Age')<40, 'Middle')
                .when(col('Age')<60, 'Senior')
                .otherwise('Older')
                 )

df=df.withColumn('Year',year(col('Date')))

df=df.withColumn('Month',month(col('Date')))





#==================WRITE DATA======================
df.write.mode('overwrite').option("header", True).csv('../output/retail_sales')

print('Data successfully written to output/retail_sales')


