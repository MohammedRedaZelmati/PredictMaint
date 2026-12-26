"""R2 of frozen model v001 on the official test, computed by Spark from its archived predictions.

Read-only: it reads hdfs:///smartpredict/models/metadata/v001/predictions_test.csv written by
batch/evaluate.py and changes nothing. Run in spark-client:
    spark-submit --master spark://spark-master:7077 docs/evidence/scripts/r2_official_evaluation.py
"""
import sys

sys.path.insert(0, "/opt/smartpredict")
from pyspark.sql import SparkSession, functions as F  # noqa: E402

from batch.train_models import METADATA_URI, evaluate_predictions  # noqa: E402

spark = SparkSession.builder.appName("smartpredict-r2-test").getOrCreate()
rows = spark.read.option("header", True).csv(f"{METADATA_URI}predictions_test.csv")
scored = rows.select(F.col("target_rul").cast("double").alias("target_rul"),
                     F.col("predicted_rul_cycles").cast("double").alias("prediction"))
median = scored.withColumn("prediction", F.lit(105.0))
print("ENGINES", scored.count())
for name, frame in (("GBT v001", scored), ("Median 105", median)):
    metrics = evaluate_predictions(frame)
    print("TEST|%s|rmse=%.4f|mae=%.4f|r2=%.4f" % (name, metrics["rmse"], metrics["mae"], metrics["r2"]))
spark.stop()
