from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def count_check(df_source: DataFrame, df_target: DataFrame, label: str = "") -> tuple:
    src = df_source.count()
    tgt = df_target.count()
    passed = src == tgt
    return src, tgt, passed


def count_within_tolerance(source_count: int, target_count: int, tolerance_pct: float = 5.0) -> bool:
    if source_count == 0:
        return target_count == 0
    diff_pct = abs(source_count - target_count) / source_count * 100
    return diff_pct <= tolerance_pct


def null_check(df: DataFrame, cols: list) -> dict:
    result = {}
    for col in cols:
        result[col] = df.filter(F.col(col).isNull()).count()
    return result


def assert_no_nulls(df: DataFrame, cols: list) -> dict:
    violations = {}
    for col in cols:
        if col not in df.columns:
            violations[col] = -1
            continue
        cnt = df.filter(F.col(col).isNull()).count()
        if cnt > 0:
            violations[col] = cnt
    return violations


def dup_check(df: DataFrame, key_cols: list) -> int:
    return (
        df.groupBy(key_cols)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )


def dup_details(df: DataFrame, key_cols: list) -> DataFrame:
    return (
        df.groupBy(key_cols)
        .count()
        .filter(F.col("count") > 1)
    )


def referential_check(fact_df: DataFrame, dim_df: DataFrame,
                      fact_col: str, dim_col: str) -> int:
    return (
        fact_df.select(fact_col)
        .join(dim_df.select(dim_col), fact_df[fact_col] == dim_df[dim_col], "left_anti")
        .count()
    )


def columns_exist_check(df: DataFrame, expected_cols: list) -> list:
    actual = set(df.columns)
    return [c for c in expected_cols if c not in actual]


def type_check(df: DataFrame, expected_schema: StructType) -> dict:
    actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    mismatches = {}
    for field in expected_schema.fields:
        actual_type = actual.get(field.name)
        if actual_type is None:
            mismatches[field.name] = f"MISSING (expected {field.dataType.simpleString()})"
        elif actual_type != field.dataType.simpleString():
            mismatches[field.name] = f"got={actual_type}, expected={field.dataType.simpleString()}"
    return mismatches


def completeness_pct(df: DataFrame, col: str) -> float:
    total = df.count()
    if total == 0:
        return 100.0
    non_null = df.filter(F.col(col).isNotNull()).count()
    return round(non_null / total * 100, 2)


def range_check(df: DataFrame, col: str, min_val, max_val) -> int:
    return df.filter(
        (F.col(col) < min_val) | (F.col(col) > max_val)
    ).count()


def domain_check(df: DataFrame, col: str, valid_values: list) -> int:
    return df.filter(~F.col(col).isin(valid_values)).count()


def regex_check(df: DataFrame, col: str, pattern: str) -> int:
    return df.filter(
        F.col(col).isNotNull() & ~F.col(col).rlike(pattern)
    ).count()


def sum_reconcile(df_a: DataFrame, df_b: DataFrame,
                  col_a: str, col_b: str, tolerance: float = 0.01) -> tuple:
    sum_a = float(df_a.agg(F.sum(col_a)).collect()[0][0] or 0)
    sum_b = float(df_b.agg(F.sum(col_b)).collect()[0][0] or 0)
    passed = abs(sum_a - sum_b) <= tolerance
    return sum_a, sum_b, passed


def scd2_current_check(df: DataFrame, nk_col: str) -> int:
    return (
        df.filter(F.col("is_current") == True)
        .groupBy(nk_col)
        .count()
        .filter((F.col("count") != 1))
        .count()
    )


def scd2_history_check(df: DataFrame, nk_col: str) -> int:
    from pyspark.sql.window import Window
    w = Window.partitionBy(nk_col).orderBy("effective_start_date")
    checked = (
        df.withColumn("prev_end", F.lag("effective_end_date").over(w))
        .filter(F.col("prev_end").isNotNull())
        .filter(F.col("effective_start_date") != F.col("prev_end"))
    )
    return checked.select(nk_col).distinct().count()


def scd2_no_overlap_check(df: DataFrame, nk_col: str) -> int:
    from pyspark.sql.window import Window
    w = Window.partitionBy(nk_col).orderBy("effective_start_date")
    checked = (
        df.withColumn("prev_end", F.lag("effective_end_date").over(w))
        .filter(F.col("prev_end").isNotNull())
        .filter(F.col("effective_start_date") < F.col("prev_end"))
    )
    return checked.count()


def scd2_end_date_null_for_current(df: DataFrame) -> int:
    return (
        df.filter(F.col("is_current") == True)
        .filter(F.col("effective_end_date").isNotNull())
        .count()
    )
