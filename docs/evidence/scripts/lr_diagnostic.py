"""Why LinearRegression diverged: same split, validation snapshots only, nothing is saved.

Run in spark-client (stop spark-archive first to free two cores):
    spark-submit docs/evidence/scripts/lr_diagnostic.py
"""
import sys; sys.path.insert(0,"/opt/smartpredict")
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.regression import LinearRegression
from batch.train_models import SILVER_URI, EXPECTED_FEATURES as FE, grouped_validation_data, evaluate_predictions, make_pipeline
s=SparkSession.builder.appName("smartpredict-lr-diagnostic").getOrCreate()
print("MASTER",s.sparkContext.master)
fit,_,snap=grouped_validation_data(s.read.parquet(SILVER_URI)); fit=fit.cache()
st=fit.agg(*[F.stddev(c).alias(c) for c in FE]).first().asDict()
const=[c for c in FE if st[c]<1e-9]; print("CONST",{c:st[c] for c in const})
def lr(**k): return LinearRegression(featuresCol="features",labelCol="target_rul",regParam=0.1,**k)
def run(name,p):
    m=p.fit(fit); l=m.stages[-1]
    print("RES",name,evaluate_predictions(m.transform(snap)),"maxcoef",max(abs(float(x)) for x in l.coefficients),"intercept",l.intercept,"iters",l.summary.totalIterations,flush=True)
run("A original 25",make_pipeline(lr(),FE))
keep=[c for c in FE if c not in const]
run("B sans constantes %d"%len(keep),make_pipeline(lr(),keep))
run("C StandardScaler 25",Pipeline(stages=[VectorAssembler(inputCols=FE,outputCol="raw"),StandardScaler(inputCol="raw",outputCol="features",withMean=True,withStd=True),lr()]))
s.stop()
