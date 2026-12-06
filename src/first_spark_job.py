from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("first_spark_job")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

print("Spark version:", spark.version)

data = [
    ("ACC001", 5000.0),
    ("ACC002", 12000.0),
    ("ACC001", 7500.0),
    ("ACC003", 300.0),
    ("ACC002", 9800.0),
]
df = spark.createDataFrame(data, ["account_id", "amount"])

result = df.groupBy("account_id").agg(
    F.count("*").alias("txn_count"),
    F.sum("amount").alias("total_amount"),
)
result.show()

spark.stop()
