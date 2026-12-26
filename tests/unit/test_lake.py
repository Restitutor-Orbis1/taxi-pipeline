from taxi_pipeline.lake import read_month, replace_month


def test_rerunning_a_month_leaves_the_others_unchanged(spark, tmp_path):
    path = str(tmp_path / "table")

    def month(name, *values):
        rows = [(value, name) for value in values]
        return spark.createDataFrame(rows, "value int, trip_month string")

    def values(name):
        return sorted(row.value for row in read_month(spark, path, name).collect())

    replace_month(month("2023-01", 1, 2), path, "2023-01")
    replace_month(month("2023-02", 3), path, "2023-02")
    replace_month(month("2023-01", 5), path, "2023-01")
    replace_month(month("2023-01", 5), path, "2023-01")

    assert values("2023-01") == [5]
    assert values("2023-02") == [3]
