"""R2 of the 11 validation candidates: same split, same seeds, nothing is saved and v001 is untouched.

Run in spark-client (stop spark-archive and spark-inference first to free the four cores):
    spark-submit --master spark://spark-master:7077 docs/evidence/scripts/r2_validation.py
Each line starting with RES| is one candidate: id|algorithm|params|rmse|mae|r2.
The RMSE must match model_v001/comparison.csv, which proves these are the same models.
"""
import itertools
import json
import sys

sys.path.insert(0, "/opt/smartpredict")
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402

from batch.train_models import (  # noqa: E402
    EXPECTED_FEATURES as FEATURES, SILVER_URI, evaluate_predictions, grouped_validation_data, make_pipeline,
)

spark = SparkSession.builder.appName("smartpredict-r2-validation").getOrCreate()
print("MASTER", spark.sparkContext.master)
fit, _, snapshots = grouped_validation_data(spark.read.parquet(SILVER_URI))
fit = fit.cache()
common = {"featuresCol": "features", "labelCol": "target_rul"}


def report(name, algorithm, params, metrics):
    print("RES|%s|%s|%s|%.6f|%.6f|%.6f" % (name, algorithm, json.dumps(params, sort_keys=True),
                                            metrics["rmse"], metrics["mae"], metrics["r2"]), flush=True)


median = fit.agg(F.percentile_approx("target_rul", 0.5, 10000).alias("m")).first()["m"]
report("B0", "Median", {"median": median},
       evaluate_predictions(snapshots.withColumn("prediction", F.lit(float(median)))))

std = fit.agg(*[F.stddev(c).alias(c) for c in FEATURES]).first().asDict()
varying = [c for c in FEATURES if std[c] > 1e-9]
for name, columns in (("M1", FEATURES), ("M1bis", varying)):
    model = make_pipeline(LinearRegression(**common, regParam=0.1), columns).fit(fit)
    report(name, "LinearRegression", {"regParam": 0.1, "features": len(columns)},
           evaluate_predictions(model.transform(snapshots)))

params = {"numTrees": 50, "maxDepth": 8}
model = make_pipeline(RandomForestRegressor(**common, seed=42, **params), FEATURES).fit(fit)
report("M2", "RandomForestRegressor", params, evaluate_predictions(model.transform(snapshots)))

for depth, iterations, step in itertools.product((3, 5), (30, 60), (0.05, 0.10)):
    params = {"maxDepth": depth, "maxIter": iterations, "stepSize": step}
    model = make_pipeline(GBTRegressor(**common, seed=42, **params), FEATURES).fit(fit)
    report("M3", "GBTRegressor", params, evaluate_predictions(model.transform(snapshots)))
spark.stop()
