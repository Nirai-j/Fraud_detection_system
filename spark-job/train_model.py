# Batch training script
# Train fraud detection model using Spark

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml import Pipeline

# 1. Initialize Spark Session
spark = SparkSession.builder \
    .appName("FraudDetectionTraining") \
    .master("local[*]") \
    .getOrCreate()

print("⏳ Loading dataset...")
# Load data from the mounted volume inside the container
df = spark.read.csv("/opt/data/Dataset.csv", header=True, inferSchema=True)

# 2. Data Cleaning & Filter (Domain Knowledge)
# In PaySim, fraud ONLY happens in 'TRANSFER' and 'CASH_OUT'. 
# We filter out other types to reduce noise and training time.
df_filtered = df.filter(col("type").isin(["TRANSFER", "CASH_OUT"]))

# Drop irrelevant columns (IDs don't predict fraud generally, they are just noise)
df_clean = df_filtered.drop("nameOrig", "nameDest", "isFlaggedFraud")

# 3. Feature Engineering
# Convert 'type' (String) to Numerical Index
indexer = StringIndexer(inputCol="type", outputCol="type_index")

# Assemble all input features into a single Vector column 'features'
feature_cols = ["step", "type_index", "amount", "oldbalanceOrg", "newbalanceOrig", "oldbalanceDest", "newbalanceDest"]
assembler = VectorAssembler(inputCols=feature_cols, outputCol="features")

# 4. Train/Test Split
train_data, test_data = df_clean.randomSplit([0.8, 0.2], seed=42)

print("🚀 Training Random Forest Model... (This may take 2-5 mins)")
rf = RandomForestClassifier(labelCol="isFraud", featuresCol="features", numTrees=50, maxDepth=10)

# Build Pipeline (Indexer -> Assembler -> Model)
pipeline = Pipeline(stages=[indexer, assembler, rf])
model = pipeline.fit(train_data)

# 5. Evaluate
predictions = model.transform(test_data)
# Calculate Accuracy (Simple manual calculation)
total = predictions.count()
correct = predictions.filter(predictions.isFraud == predictions.prediction).count()
accuracy = correct / total
print(f"✅ Model Accuracy: {accuracy:.4f}")

# 6. Save the Model
model_path = "/opt/spark-job/fraud_model"
model.write().overwrite().save(model_path)
print(f"💾 Model saved to: {model_path}")