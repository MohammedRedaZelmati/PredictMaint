"""R2 metric and EDA statistics on small synthetic frames (Spark tests run in the cluster image)."""
import pytest

from tests.test_streaming_sink import requires_spark, spark  # noqa: F401  (shared fixture and marker)


@requires_spark
def test_evaluate_predictions_returns_r2(spark):
    from batch.train_models import evaluate_predictions

    rows = [(10.0, 12.0), (20.0, 18.0), (30.0, 33.0), (40.0, 37.0)]
    frame = spark.createDataFrame(rows, ["target_rul", "prediction"])
    metrics = evaluate_predictions(frame)
    mean = sum(t for t, _ in rows) / len(rows)
    expected = 1 - sum((p - t) ** 2 for t, p in rows) / sum((t - mean) ** 2 for t, _ in rows)
    assert metrics["r2"] == pytest.approx(expected)
    assert set(metrics) == {"rmse", "mae", "r2"}


@requires_spark
def test_constant_prediction_has_zero_r2_and_worse_has_negative(spark):
    from batch.train_models import evaluate_predictions

    targets = [10.0, 20.0, 30.0, 40.0]
    on_mean = spark.createDataFrame([(t, 25.0) for t in targets], ["target_rul", "prediction"])
    far = spark.createDataFrame([(t, 105.0) for t in targets], ["target_rul", "prediction"])
    assert evaluate_predictions(on_mean)["r2"] == pytest.approx(0.0, abs=1e-12)
    assert evaluate_predictions(far)["r2"] < 0


@requires_spark
def test_eda_statistics_find_constant_columns_and_correlation(spark):
    from batch import eda

    rows = [(1, cycle, 0.0, 518.67, float(cycle), float(10 - cycle), 10 - cycle) for cycle in range(1, 11)]
    columns = ["engine_id", "cycle", "op_setting_1", "sensor_01", "sensor_02", "sensor_03", "target_rul"]
    frame = spark.createDataFrame(rows, columns)
    original = eda.VARIABLES
    eda.VARIABLES = ["cycle", "op_setting_1", "sensor_01", "sensor_02", "sensor_03"]
    try:
        stats = {row["variable"]: row for row in eda.describe(spark, {"train": frame}).collect()}
        corr = {row["variable"]: row["pearson_rul"] for row in eda.correlations_with_rul(spark, frame).collect()}
    finally:
        eda.VARIABLES = original
    assert stats["sensor_01"]["std"] == 0.0 and stats["sensor_01"]["nulls"] == 0
    assert stats["cycle"]["count"] == 10 and stats["cycle"]["median"] == 5.0
    assert corr["sensor_02"] == pytest.approx(-1.0)
    assert corr["sensor_03"] == pytest.approx(1.0)
    assert corr["sensor_01"] is None  # constant column: Pearson undefined
