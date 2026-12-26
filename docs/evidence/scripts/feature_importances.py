"""Print the feature importances stored in the frozen v001 PipelineModel (read only).

    spark-submit docs/evidence/scripts/feature_importances.py
"""
import json
from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
s=SparkSession.builder.appName("read-importances").getOrCreate()
m=PipelineModel.load("hdfs://namenode:8020/smartpredict/models/rul_pipeline/v001/")
f=[c for c in json.load(open("/opt/smartpredict/contracts/feature_columns.json"))["features"]]
g=m.stages[-1]
print("IMP",json.dumps(sorted(zip(f,[float(x) for x in g.featureImportances.toArray()]),key=lambda t:-t[1])))
print("STAGES",[type(x).__name__ for x in m.stages],g.getNumTrees,g.totalNumNodes)
s.stop()
