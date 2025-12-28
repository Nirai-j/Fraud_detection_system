from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
from pyspark.ml import PipelineModel

# 1. Initialize Spark Session
spark = SparkSession.builder \
    .appName("FraudDetectorStreaming") \
    .master("local[*]") \
    .getOrCreate()

# Reduce log noise
spark.sparkContext.setLogLevel("ERROR")

# 2. Define the Schema (Matches your CSV columns)
schema = StructType([
    StructField("step", IntegerType()),
    StructField("type", StringType()),
    StructField("amount", DoubleType()),
    StructField("nameOrig", StringType()),
    StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()),
    StructField("nameDest", StringType()),
    StructField("oldbalanceDest", DoubleType()),
    StructField("newbalanceDest", DoubleType()),
    StructField("isFlaggedFraud", IntegerType())
])

# 3. Load the Pre-Trained Model
print("⏳ Loading the trained model...")
# Ensure this path matches where your training script saved the model
model = PipelineModel.load("/opt/spark-job/fraud_model")
print("✅ Model loaded successfully!")

# 4. Read from Kafka
# We connect to the INTERNAL port (29092) because we are inside the Docker network
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka-broker:29092") \
    .option("subscribe", "financial_transactions") \
    .option("startingOffsets", "earliest") \
    .load()

# 5. Parse the Data
json_df = kafka_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# --- CRITICAL FIX HERE ---
# The model was trained ONLY on 'TRANSFER' and 'CASH_OUT'.
# We MUST filter out 'PAYMENT', 'CASH_IN', 'DEBIT' before prediction.
filtered_df = json_df.filter(col("type").isin(["TRANSFER", "CASH_OUT"]))

# 6. Make Predictions
# We use 'filtered_df' now, not 'json_df'
predictions = model.transform(filtered_df)

# 7. Select relevant columns to display
output_df = predictions.select(
    "type", "amount", "oldbalanceOrg", "newbalanceOrig", "prediction"
)

# 8. Output to Console
query = output_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", "false") \
    .start()

print("🚀 Streaming started... Filtering for TRANSFER/CASH_OUT only...")
query.awaitTermination()