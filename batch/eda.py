"""FD001 exploratory data analysis with Spark: statistics, distributions and correlations.

Read-only on Bronze and Silver. Each result is a small CSV written to HDFS under gold/eda/ so the
report charts come from cluster output, not from a local re-computation.
"""

import argparse

from batch.data_quality import MEASUREMENT_COLUMNS, deduplicate_bronze


BRONZE_URI = "hdfs://namenode:8020/smartpredict/bronze/engine_events/"
SILVER_URI = "hdfs://namenode:8020/smartpredict/silver/train_labeled/"
EDA_URI = "hdfs://namenode:8020/smartpredict/gold/eda/"
VARIABLES = ["cycle", *MEASUREMENT_COLUMNS]
STATS = ("count", "mean", "std", "min", "p25", "median", "p75", "max")
RUL_BIN = 10


def describe(spark, frames):
    """Per split and variable: summary statistics, nulls and IQR outliers (one pass each)."""
    from pyspark.sql import functions as F

    rows = []
    for split, frame in frames.items():
        expressions = []
        for name in VARIABLES:
            column = F.col(name)
            expressions += [
                F.count(column).alias(f"{name}|count"), F.mean(column).alias(f"{name}|mean"),
                F.stddev(column).alias(f"{name}|std"), F.min(column).alias(f"{name}|min"),
                F.percentile_approx(column, 0.25, 10000).alias(f"{name}|p25"),
                F.percentile_approx(column, 0.5, 10000).alias(f"{name}|median"),
                F.percentile_approx(column, 0.75, 10000).alias(f"{name}|p75"),
                F.max(column).alias(f"{name}|max"),
                F.sum(column.isNull().cast("int")).alias(f"{name}|nulls"),
            ]
        values = frame.agg(*expressions).first().asDict()
        outlier_terms = []
        for name in VARIABLES:
            q1, q3 = values[f"{name}|p25"], values[f"{name}|p75"]
            spread = q3 - q1
            outlier_terms.append(F.sum(
                ((F.col(name) < q1 - 1.5 * spread) | (F.col(name) > q3 + 1.5 * spread)).cast("int")
            ).alias(name))
        outliers = frame.agg(*outlier_terms).first().asDict()
        for name in VARIABLES:
            # One column type per field (cycle is an integer, sensors are doubles).
            rows.append((split, name, int(values[f"{name}|count"]),
                         *(float(values[f"{name}|{stat}"]) for stat in STATS[1:]),
                         int(values[f"{name}|nulls"]), int(outliers[name])))
    columns = ["split", "variable", *STATS, "nulls", "iqr_outliers"]
    return spark.createDataFrame(rows, columns)


def correlations_with_rul(spark, train):
    from pyspark.sql import functions as F

    values = train.agg(*[F.corr(name, "target_rul").alias(name) for name in VARIABLES]).first().asDict()
    return spark.createDataFrame([(name, values[name]) for name in VARIABLES], ["variable", "pearson_rul"])


def correlation_matrix(spark, train, variables):
    """Pearson matrix between the non-constant variables, in long format."""
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.stat import Correlation

    vectors = VectorAssembler(inputCols=variables, outputCol="features").transform(train)
    matrix = Correlation.corr(vectors, "features", "pearson").head()[0].toArray()
    rows = [(a, b, float(matrix[i][j])) for i, a in enumerate(variables) for j, b in enumerate(variables)]
    return spark.createDataFrame(rows, ["variable_a", "variable_b", "pearson"])


def lifetimes(train, test):
    from pyspark.sql import functions as F

    def per_engine(frame, split):
        return frame.groupBy("engine_id").agg(F.max("cycle").alias("cycles")).select(
            F.lit(split).alias("split"), "engine_id", "cycles")

    return per_engine(train, "train").unionByName(per_engine(test, "test"))


def rul_histogram(train):
    from pyspark.sql import functions as F

    binned = train.withColumn("rul_bin", (F.floor(F.col("target_rul") / RUL_BIN) * RUL_BIN).cast("int"))
    return binned.groupBy("rul_bin").agg(
        F.count("*").alias("cycles"),
        F.sum((F.col("target_rul") == 125).cast("int")).alias("at_cap"),
    ).orderBy("rul_bin")


def sensor_by_rul(spark, train, variables):
    """Mean, 10th and 90th percentile of every variable per bin of RUL (train)."""
    from pyspark.sql import functions as F

    binned = train.withColumn("rul_bin", (F.floor(F.col("target_rul") / RUL_BIN) * RUL_BIN).cast("int"))
    expressions = []
    for name in variables:
        expressions += [F.mean(name).alias(f"{name}|mean"),
                        F.percentile_approx(name, 0.1, 10000).alias(f"{name}|p10"),
                        F.percentile_approx(name, 0.9, 10000).alias(f"{name}|p90")]
    result = binned.groupBy("rul_bin").agg(F.count("*").alias("cycles"), *expressions).collect()
    rows = [(row["rul_bin"], name, row[f"{name}|mean"], row[f"{name}|p10"], row[f"{name}|p90"], row["cycles"])
            for row in result for name in variables]
    return spark.createDataFrame(rows, ["rul_bin", "variable", "mean", "p10", "p90", "cycles"]).orderBy(
        "variable", "rul_bin")


def compute_eda(spark, bronze, silver):
    from pyspark.sql import functions as F

    logical = deduplicate_bronze(bronze)
    test = logical.filter(F.col("source_split") == "test")
    train = silver.cache()
    stats = describe(spark, {"train": train, "test": test})
    constant = [row["variable"] for row in stats.filter((F.col("split") == "train") & (F.col("std") == 0.0))
                .select("variable").collect()]
    varying = [name for name in VARIABLES if name not in constant]
    sensors = [name for name in varying if name.startswith("sensor_")]
    return {
        "describe": stats,
        "corr_rul": correlations_with_rul(spark, train),
        "corr_matrix": correlation_matrix(spark, train, varying),
        "lifetimes": lifetimes(train, test),
        "rul_histogram": rul_histogram(train),
        "sensor_by_rul": sensor_by_rul(spark, train, sensors),
    }


def main():
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F

    parser = argparse.ArgumentParser()
    parser.add_argument("--bronze-uri", default=BRONZE_URI)
    parser.add_argument("--silver-uri", default=SILVER_URI)
    parser.add_argument("--eda-uri", default=EDA_URI)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("smartpredict-fd001-eda").getOrCreate()
    if spark.sparkContext.master != "spark://spark-master:7077":
        raise RuntimeError("Submit eda.py to spark://spark-master:7077")
    results = compute_eda(spark, spark.read.parquet(args.bronze_uri), spark.read.parquet(args.silver_uri))
    for name, frame in results.items():
        rounded = frame.select(*[F.round(F.col(c), 6).alias(c) if t == "double" else F.col(c)
                                 for c, t in frame.dtypes])
        rounded.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{args.eda_uri}{name}")
        print(f"EDA {name}: {frame.count()} rows -> {args.eda_uri}{name}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
