"""NYC Yellow Taxi analytics job for Microsoft Fabric (OneLake) and local Spark.

Lakehouse Files layout:
- input : Files/inputs/<dataset file>
- output: Files/outputs/<run_id>/result.json
          Files/outputs/<run_id>/tasks/<task>.json (7 task files)

Exposed as run_analysis(spark, params) for the Fabric notebook and as a CLI
script for local Spark runs:
    spark-submit spark_jobs/taxi_analysis.py --run-id local-001 \
        --input-path Files/inputs/yellow_tripdata_2024-01.parquet
"""
import argparse
import json
import math
import os
import sys
import time

try:  # normal package-style import (or notebook module registry)
    import taxi_helpers
except ImportError:  # standalone script: add this folder to sys.path
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import taxi_helpers

try:  # PySpark is available in Fabric/Spark; guarded so tests can import pure helpers.
    from pyspark import StorageLevel
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.evaluation import ClusteringEvaluator, RegressionEvaluator
    from pyspark.ml.feature import StandardScaler, VectorAssembler
    from pyspark.ml.regression import LinearRegression
    from pyspark.ml.stat import Correlation
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    PYSPARK_AVAILABLE = True
except ImportError:
    StorageLevel = None
    KMeans = RegressionEvaluator = ClusteringEvaluator = None
    StandardScaler = VectorAssembler = LinearRegression = Correlation = None
    SparkSession = F = None
    PYSPARK_AVAILABLE = False

REQUIRED_COLUMNS = (
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "fare_amount",
    "total_amount",
)
SUPPORTED_FORMATS = ("parquet", "csv", "json")
MISSING_STRATEGIES = ("drop", "fill_mean", "none")


def safe_round(value, digits=4, default=None):
    """Round a numeric value and return `default` for None/NaN/Inf (valid JSON)."""
    if value is None:
        return default
    try:
        number = float(value)
    except (TypeError, ValueError):
        return default
    if math.isnan(number) or math.isinf(number):
        return default
    return round(number, digits)


def _param_getter(params):
    if isinstance(params, dict):
        return lambda key, default=None: params.get(key, default)
    return lambda key, default=None: getattr(params, key, default)


def normalize_params(params):
    """Validate notebook/CLI parameters (RunNotebook sends every value as text)."""
    get = _param_getter(params)
    run_id_raw = get("run_id", None)
    if run_id_raw in (None, ""):
        run_id_raw = get("job_id", None)
    run_id = taxi_helpers.validate_run_id(run_id_raw)

    input_path = str(get("input_path", "") or "").strip().replace("\\", "/")
    if not input_path:
        raise ValueError(
            "input_path is required (for example Files/inputs/yellow_tripdata_2024-01.parquet)."
        )
    if ".." in input_path.split("/"):
        raise ValueError(f"input_path must not contain '..': {input_path!r}")

    file_format = str(get("file_format", "parquet") or "parquet").strip().lower().lstrip(".")
    if file_format not in SUPPORTED_FORMATS:
        raise ValueError(
            f"Unsupported file_format {file_format!r}. Allowed: " + ", ".join(SUPPORTED_FORMATS)
        )

    output_dir = str(get("output_dir", "") or "").strip()
    out_paths = taxi_helpers.output_relative_paths(run_id, output_dir)

    operations = taxi_helpers.parse_operations(get("operations", "") or "")

    missing_strategy = str(get("missing_strategy", "drop") or "drop").strip().lower()
    if missing_strategy not in MISSING_STRATEGIES:
        raise ValueError(
            f"Invalid missing_strategy {missing_strategy!r}. Allowed: " + ", ".join(MISSING_STRATEGIES)
        )

    drop_duplicates = taxi_helpers.parse_bool(get("drop_duplicates", True), default=True)
    filter_expr = str(get("filter_expr", "") or "").strip()
    months_raw = get("months", "")
    if isinstance(months_raw, (list, tuple)):
        months_list = taxi_helpers.parse_months_strict(",".join(str(x) for x in months_raw))
    else:
        months_list = taxi_helpers.parse_months_strict(months_raw)

    k_raw = get("k_clusters", 4)
    try:
        k_clusters = int(str(k_raw).strip()) if str(k_raw).strip() != "" else 4
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid k_clusters value: {k_raw!r}") from exc
    if k_clusters < 2:
        raise ValueError("k_clusters must be >= 2.")

    workers_raw = get("workers", None)
    workers = None
    if workers_raw not in (None, ""):
        try:
            workers = int(str(workers_raw).strip())
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Invalid workers value: {workers_raw!r}") from exc
        if workers < 1:
            raise ValueError("workers must be >= 1 when provided.")

    return {
        "run_id": run_id,
        "input_path": input_path,
        "file_format": file_format,
        "output_dir": out_paths["output_dir"],
        "result_file": out_paths["result_file"],
        "output_files": out_paths["task_files"],
        "operations": operations,
        "missing_strategy": missing_strategy,
        "drop_duplicates": drop_duplicates,
        "filter_expr": filter_expr,
        "months": months_list,
        "k_clusters": k_clusters,
        "workers": workers,
    }


def get_cluster_info(spark, workers_override=None):
    sc = spark.sparkContext
    cores = sc.defaultParallelism
    if workers_override is not None:
        return int(workers_override), cores

    # Check Spark executor configuration keys before falling back to JVM tracker.
    for conf_key in (
        "spark.executor.instances",
        "spark.dynamicAllocation.maxExecutors",
    ):
        try:
            raw = spark.conf.get(conf_key, None)
            if raw is not None and str(raw).strip() != "":
                return int(raw), cores
        except Exception:
            continue

    # Last resort: count executors via the JVM status tracker (driver excluded).
    try:
        jsc = getattr(sc, "_jsc", None)
        if jsc is not None:
            exec_infos = jsc.sc().statusTracker().getExecutorInfos()
            return max(len(exec_infos) - 1, 0), cores
    except Exception:
        pass
    return None, cores


def validate_required_columns(df):
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        preview = ", ".join(df.columns[:15])
        if len(df.columns) > 15:
            preview += ", ..."
        raise ValueError(
            "Dataset is missing required NYC Taxi columns: "
            + ", ".join(missing)
            + ". Required columns: "
            + ", ".join(REQUIRED_COLUMNS)
            + f". Found {len(df.columns)} column(s): {preview}"
        )


def validate_filter_expr(df, expr):
    expr = (expr or "").strip()
    if not expr:
        return ""
    if ";" in expr:
        raise ValueError("Invalid filter expression: ';' is not allowed.")
    try:
        # Touching .schema forces Spark to analyze the expression now, so bad
        # columns/functions fail fast with a clear message instead of mid-job.
        _ = df.filter(expr).schema
    except Exception as exc:
        raise ValueError(f"Invalid filter expression '{expr}': {exc}") from exc
    return expr


def compute_prep_measures(df, row_count):
    columns = [{"name": name, "type": dtype} for name, dtype in df.dtypes]
    num_cols = [
        name for name, dtype in df.dtypes
        if dtype.split("(")[0].lower() in ("int", "bigint", "double", "float", "decimal")
    ]
    agg_exprs = []
    for c in df.columns:
        agg_exprs.append(F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"{c}__null"))
        agg_exprs.append(F.approx_count_distinct(F.col(c)).alias(f"{c}__distinct"))
    for c in num_cols:
        agg_exprs.extend([
            F.min(F.col(c)).alias(f"{c}__min"),
            F.max(F.col(c)).alias(f"{c}__max"),
            F.mean(F.col(c)).alias(f"{c}__mean"),
            F.percentile_approx(F.col(c), 0.5).alias(f"{c}__median"),
            F.stddev(F.col(c)).alias(f"{c}__stddev"),
        ])

    row = df.agg(*agg_exprs).collect()[0].asDict() if agg_exprs else {}

    column_stats = []
    for c in df.columns:
        nulls = int(row.get(f"{c}__null") or 0)
        pct = round((nulls / row_count) * 100, 2) if row_count > 0 else 0.0
        column_stats.append({
            "column": c,
            "missing_count": nulls,
            "missing_percent": pct,
            "distinct_count": int(row.get(f"{c}__distinct") or 0),
        })

    numeric_summary = []
    for c in num_cols:
        numeric_summary.append({
            "column": c,
            "min": safe_round(row.get(f"{c}__min"), 3),
            "max": safe_round(row.get(f"{c}__max"), 3),
            "mean": safe_round(row.get(f"{c}__mean"), 3),
            "median": safe_round(row.get(f"{c}__median"), 3),
            "stddev": safe_round(row.get(f"{c}__stddev"), 3),
        })

    return {
        "row_count": row_count,
        "column_count": len(columns),
        "columns": columns,
        "column_stats": column_stats,
        "numeric_summary": numeric_summary,
    }


def load_input_df(spark, path, fmt):
    fmt = (fmt or "parquet").lower()
    if fmt == "parquet":
        return spark.read.parquet(path)
    if fmt == "csv":
        return spark.read.option("header", "true").option("inferSchema", "true").csv(path)
    if fmt == "json":
        return spark.read.option("multiline", "true").json(path)
    raise ValueError(f"Unsupported format: {fmt}")


def add_time_columns(df):
    return (
        df.withColumn("tpep_pickup_datetime", F.to_timestamp(F.col("tpep_pickup_datetime")))
        .withColumn("tpep_dropoff_datetime", F.to_timestamp(F.col("tpep_dropoff_datetime")))
        .withColumn(
            "duration_min",
            (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60.0,
        )
        .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_weekday", F.weekday("tpep_pickup_datetime") + 1)
        .withColumn("pickup_month", F.date_format("tpep_pickup_datetime", "yyyy-MM"))
    )


def apply_prep_operations(df, params):
    """Apply the selected data-preparation operations and return (df, applied list)."""
    selected = params.get("operations")
    if selected is None:
        # Default "all" mode: options mirror the frontend job request.
        missing_mode = params["missing_strategy"]
        do_duplicates = bool(params["drop_duplicates"])
        do_sanity = True
        do_months = bool(params["months"])
        do_filter = bool(params["filter_expr"])
    else:
        selected_set = set(selected)
        if "drop_missing" in selected_set and "fill_mean" in selected_set:
            raise ValueError("Choose either drop_missing or fill_mean, not both.")
        if "drop_missing" in selected_set:
            missing_mode = "drop"
        elif "fill_mean" in selected_set:
            missing_mode = "fill_mean"
        else:
            missing_mode = "none"
        do_duplicates = "drop_duplicates" in selected_set
        do_sanity = "sanity_filter" in selected_set
        do_months = "month_filter" in selected_set
        do_filter = "filter_expr" in selected_set

    ops_applied = []
    if missing_mode == "drop":
        df = df.dropna(subset=["fare_amount", "trip_distance", "duration_min", "passenger_count", "PULocationID"])
        ops_applied.append("Dropped rows with null required fields")
    elif missing_mode == "fill_mean":
        means = df.agg(
            F.mean("passenger_count").alias("p"),
            F.mean("trip_distance").alias("d"),
            F.mean("duration_min").alias("dur"),
        ).collect()[0]
        df = df.fillna({
            "passenger_count": float(means["p"] or 1.0),
            "trip_distance": float(means["d"] or 1.0),
            "duration_min": float(means["dur"] or 5.0),
        }).dropna(subset=["fare_amount", "tpep_pickup_datetime"])
        ops_applied.append("Filled missing numeric features with column mean")

    if do_duplicates:
        df = df.dropDuplicates()
        ops_applied.append("Removed duplicate records")

    if do_sanity:
        # Standard NYC Taxi sanity bounds
        df = df.filter(
            (F.col("fare_amount") > 0)
            & (F.col("fare_amount") < 500)
            & (F.col("trip_distance") > 0)
            & (F.col("trip_distance") < 200)
            & (F.col("duration_min") > 0)
            & (F.col("duration_min") < 300)
            & (F.col("passenger_count") >= 1)
        )
        ops_applied.append("Filtered invalid fares, zero/extreme distances, and invalid durations")

    if do_months and params["months"]:
        df = df.filter(F.col("pickup_month").isin(params["months"]))
        ops_applied.append("Filtered pickup months: " + ", ".join(params["months"]))

    if do_filter:
        filter_expr = validate_filter_expr(df, params["filter_expr"])
        if filter_expr:
            df = df.filter(filter_expr)
            ops_applied.append(f"Applied custom filter: {filter_expr}")

    return df, ops_applied


def run_analysis(spark, params):
    """Run the full pipeline and write OneLake JSON outputs. Returns the result dict."""
    if not PYSPARK_AVAILABLE:
        raise RuntimeError("PySpark is required to run the analysis.")
    cfg = normalize_params(params)
    run_id = cfg["run_id"]
    df = None
    raw_df = None
    train_df = None
    test_df = None
    preds = None
    km_vec = None
    km_scaled = None
    clustered = None
    total_start = time.time()
    try:
        workers, cores = get_cluster_info(spark, cfg["workers"])
        shuffle_parts = max(min(int(cores or 8) * 2, 64), 16)
        for conf_key, conf_val in (
            ("spark.sql.shuffle.partitions", str(shuffle_parts)),
            ("spark.sql.adaptive.enabled", "true"),
            ("spark.sql.adaptive.coalescePartitions.enabled", "true"),
        ):
            try:
                spark.conf.set(conf_key, conf_val)
            except Exception:
                pass

        # 1. Load, validate, and prepare (all in-memory; no intermediate Parquet copy)
        t0 = time.time()
        raw_df = load_input_df(spark, cfg["input_path"], cfg["file_format"]).cache()
        validate_required_columns(raw_df)
        rows_raw = raw_df.count()
        if rows_raw == 0:
            raise ValueError("Input dataset is empty (0 rows).")
        before_measures = compute_prep_measures(raw_df, rows_raw)

        prepared = add_time_columns(raw_df)
        df, ops_applied = apply_prep_operations(prepared, cfg)
        df = df.cache()
        rows_clean = df.count()
        if rows_clean == 0:
            raise ValueError(
                "No rows left after data preparation. Check missing_strategy, "
                "drop_duplicates, operations, months, and filter_expr."
            )
        after_measures = compute_prep_measures(df, rows_clean)
        try:
            raw_df.unpersist()
        except Exception:
            pass
        raw_df = None
        t_load_clean = round(time.time() - t0, 3)

        # 2. Analytics (Overview, By Hour, By Weekday, Top Zones, Correlation)
        t1 = time.time()
        ov_row = df.agg(
            F.count("*").alias("total_trips"),
            F.mean("fare_amount").alias("avg_fare"),
            F.mean("trip_distance").alias("avg_distance_miles"),
            F.mean("duration_min").alias("avg_duration_min"),
            F.sum("total_amount").alias("total_revenue"),
        ).collect()[0]

        overview = {
            "total_trips": int(ov_row["total_trips"] or 0),
            "avg_fare": safe_round(ov_row["avg_fare"], 2, 0.0),
            "avg_distance_miles": safe_round(ov_row["avg_distance_miles"], 2, 0.0),
            "avg_duration_min": safe_round(ov_row["avg_duration_min"], 2, 0.0),
            "total_revenue": safe_round(ov_row["total_revenue"], 2, 0.0),
        }

        hour_rows = (
            df.groupBy("pickup_hour")
            .agg(F.count("*").alias("trips"), F.mean("fare_amount").alias("avg_fare"))
            .collect()
        )
        by_hour = taxi_helpers.fill_missing_hours(
            [{"hour": r["pickup_hour"], "trips": r["trips"], "avg_fare": r["avg_fare"]} for r in hour_rows]
        )

        day_rows = (
            df.groupBy("pickup_weekday")
            .agg(F.count("*").alias("trips"), F.mean("fare_amount").alias("avg_fare"))
            .collect()
        )
        by_weekday = taxi_helpers.fill_missing_weekdays(
            [{"weekday": r["pickup_weekday"], "trips": r["trips"], "avg_fare": r["avg_fare"]} for r in day_rows]
        )

        zone_rows = (
            df.groupBy("PULocationID")
            .agg(F.count("*").alias("trips"), F.mean("fare_amount").alias("avg_fare"))
            .orderBy(F.desc("trips"), F.asc("PULocationID"))
            .limit(10)
            .collect()
        )
        top_zones = [
            {
                "zone_id": int(r["PULocationID"]),
                "zone_name": taxi_helpers.get_zone_name(r["PULocationID"]),
                "trips": int(r["trips"]),
                "avg_fare": safe_round(r["avg_fare"], 2, 0.0),
            }
            for r in zone_rows
        ]

        # Feature correlation with fare_amount
        corr_cols = ["trip_distance", "duration_min", "passenger_count", "pickup_hour", "fare_amount"]
        corr_vec = VectorAssembler(inputCols=corr_cols, outputCol="corr_vec", handleInvalid="skip").transform(
            df.select([F.col(c).cast("double") for c in corr_cols]).dropna()
        )
        corr_matrix = Correlation.corr(corr_vec.select("corr_vec"), "corr_vec", "pearson").head()[0].toArray()
        target_idx = corr_cols.index("fare_amount")
        feature_correlations = [
            {"feature": c, "pearson_r": safe_round(corr_matrix[target_idx][i], 4, 0.0)}
            for i, c in enumerate(corr_cols)
            if i != target_idx
        ]
        t_analytics = round(time.time() - t1, 3)

        # 3. Supervised Learning: Linear Regression (target = fare_amount)
        t2 = time.time()
        lr_features = ["trip_distance", "duration_min", "passenger_count", "pickup_hour", "PULocationID"]
        lr_df = df.select([F.col(c).cast("double") for c in lr_features + ["fare_amount"]]).dropna()
        lr_vec = VectorAssembler(inputCols=lr_features, outputCol="features", handleInvalid="skip").transform(lr_df)

        train_df, test_df = lr_vec.randomSplit([0.8, 0.2], seed=42)
        train_df = train_df.cache()
        test_df = test_df.cache()
        train_rows = train_df.count()
        test_rows = test_df.count()
        if test_rows == 0:
            try:
                test_df.unpersist()
            except Exception:
                pass
            test_df = train_df
            test_rows = train_rows

        lr = LinearRegression(featuresCol="features", labelCol="fare_amount", maxIter=50, aggregationDepth=3)
        lr_model = lr.fit(train_df)
        preds = lr_model.transform(test_df).cache()

        rmse = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="rmse").evaluate(preds)
        mae = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="mae").evaluate(preds)
        r2 = RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction", metricName="r2").evaluate(preds)

        coefficients = {
            feat: safe_round(val, 4, 0.0) for feat, val in zip(lr_features, lr_model.coefficients.toArray())
        }
        sample_preds = [
            {
                "actual": safe_round(r["fare_amount"], 2, 0.0),
                "predicted": safe_round(r["prediction"], 2, 0.0),
            }
            for r in preds.select("fare_amount", "prediction").limit(200).collect()
        ]
        for tmp_df in (preds, train_df, test_df):
            if tmp_df is not None:
                try:
                    tmp_df.unpersist()
                except Exception:
                    pass
        preds = None
        train_df = None
        test_df = None
        t_lr = round(time.time() - t2, 3)

        # 4. Unsupervised Learning: K-Means Clustering (trip_distance & fare_amount)
        t3 = time.time()
        km_features = ["trip_distance", "fare_amount"]
        km_df = df.select([F.col(c).cast("double") for c in km_features]).dropna()
        km_vec = VectorAssembler(inputCols=km_features, outputCol="raw_features", handleInvalid="skip").transform(km_df).cache()
        km_scaled = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=True).fit(km_vec).transform(km_vec).cache()
        try:
            km_vec.unpersist()
        except Exception:
            pass
        km_vec = None

        kmeans = KMeans(featuresCol="features", k=cfg["k_clusters"], seed=42, maxIter=30)
        km_model = kmeans.fit(km_scaled)
        clustered = km_model.transform(km_scaled).cache()

        silhouette = ClusteringEvaluator(featuresCol="features", metricName="silhouette").evaluate(clustered)

        cluster_stats = (
            clustered.groupBy("prediction")
            .agg(
                F.count("*").alias("size"),
                F.mean("trip_distance").alias("c_dist"),
                F.mean("fare_amount").alias("c_fare"),
            )
            .orderBy("prediction")
            .collect()
        )
        clusters = [
            {
                "id": int(r["prediction"]),
                "size": int(r["size"]),
                "centroid": {
                    "trip_distance": safe_round(r["c_dist"], 2, 0.0),
                    "fare_amount": safe_round(r["c_fare"], 2, 0.0),
                },
            }
            for r in cluster_stats
        ]

        sample_points = [
            {
                "trip_distance": safe_round(r["trip_distance"], 2, 0.0),
                "fare_amount": safe_round(r["fare_amount"], 2, 0.0),
                "cluster": int(r["prediction"]),
            }
            for r in clustered.select("trip_distance", "fare_amount", "prediction").limit(500).collect()
        ]
        for tmp_df in (clustered, km_scaled):
            if tmp_df is not None:
                try:
                    tmp_df.unpersist()
                except Exception:
                    pass
        clustered = None
        km_scaled = None
        t_km = round(time.time() - t3, 3)
        t_total = round(time.time() - total_start, 3)


        generated_at = taxi_helpers.utc_now_iso()
        linear_regression = {
            "target": "fare_amount",
            "features": lr_features,
            "intercept": safe_round(lr_model.intercept, 4, 0.0),
            "coefficients": coefficients,
            "metrics": {
                "rmse": safe_round(rmse, 4, 0.0),
                "mae": safe_round(mae, 4, 0.0),
                "r2": safe_round(r2, 4, 0.0),
            },
            "train_rows": train_rows,
            "test_rows": test_rows,
            "sample_predictions": sample_preds,
        }
        kmeans_result = {
            "k": cfg["k_clusters"],
            "features": km_features,
            "silhouette": safe_round(silhouette, 4, 0.0),
            "clusters": clusters,
            "sample_points": sample_points,
        }
        data_prep = {
            "operations_applied": ops_applied,
            "before_measures": before_measures,
            "after_measures": after_measures,
        }
        timings = {
            "load_clean": t_load_clean,
            "analytics": t_analytics,
            "linear_regression": t_lr,
            "kmeans": t_km,
            "total": t_total,
        }
        output_files = dict(cfg["output_files"])

        result = {
            "schema_version": "1.0",
            "meta": {
                "run_id": run_id,
                "generated_at": generated_at,
                "months": cfg["months"],
                "rows_raw": rows_raw,
                "rows_clean": rows_clean,
                "spark_version": spark.version,
                "workers": workers,
                "cores": cores,
                "output_dir": cfg["output_dir"],
                "result_file": cfg["result_file"],
                "output_files": output_files,
            },
            "overview": overview,
            "by_hour": by_hour,
            "by_weekday": by_weekday,
            "top_zones": top_zones,
            "models": {
                "linear_regression": linear_regression,
                "kmeans": kmeans_result,
            },
            "timings": timings,
            "data_prep": data_prep,
            "feature_correlations": feature_correlations,
        }

        # 5. Write 7 independent task files first, then the single result.json file last
        # (the backend can treat the presence of result.json as the completion marker).
        task_outputs = taxi_helpers.split_task_outputs(result)
        for task_name in taxi_helpers.TASK_NAMES:
            envelope = taxi_helpers.build_task_envelope(
                run_id, task_name, generated_at, task_outputs[task_name]
            )
            taxi_helpers.write_json_file(output_files[task_name], envelope)

        json.dumps(result, allow_nan=False)  # fail before writing if non-finite values slipped in
        taxi_helpers.write_json_file(cfg["result_file"], result)

        print(
            f"NYC Taxi run {run_id} finished in {t_total}s "
            f"(rows_raw={rows_raw}, rows_clean={rows_clean}, workers={workers}, cores={cores})"
        )
        print(f"Wrote {cfg['result_file']} and {len(output_files)} task files under {cfg['output_dir']}/tasks/")
        return result
    finally:
        if df is not None:
            try:
                df.unpersist()
            except Exception:
                pass
        for tmp_df in (raw_df, train_df, test_df, preds, km_vec, km_scaled, clustered):
            if tmp_df is not None:
                try:
                    tmp_df.unpersist()
                except Exception:
                    pass


def build_arg_parser():
    parser = argparse.ArgumentParser(
        description="NYC Yellow Taxi PySpark analysis (Microsoft Fabric OneLake / local Spark)."
    )
    parser.add_argument("--run-id", "--job-id", dest="run_id", required=True)
    parser.add_argument(
        "--input-path",
        required=True,
        help="Lakehouse input path (for example Files/inputs/yellow_tripdata_2024-01.parquet) or a local path.",
    )
    parser.add_argument(
        "--output-dir",
        default="",
        help="Defaults to Files/outputs/<run_id> (must stay under Files/ for Fabric runs).",
    )
    parser.add_argument("--file-format", default="parquet", help="parquet | csv | json")
    parser.add_argument(
        "--operations",
        default="all",
        help="all or comma-separated: drop_missing, fill_mean, drop_duplicates, sanity_filter, month_filter, filter_expr",
    )
    parser.add_argument("--missing-strategy", default="drop", help="drop | fill_mean | none (used when operations=all)")
    parser.add_argument("--drop-duplicates", default="true")
    parser.add_argument("--filter-expr", default="")
    parser.add_argument("--k-clusters", type=int, default=4)
    parser.add_argument("--months", default="", help="Comma-separated YYYY-MM; empty = all months")
    parser.add_argument("--workers", type=int, default=None, help="Optional executor count override for metadata")
    return parser


def main(argv=None):
    args = build_arg_parser().parse_args(argv)
    try:
        cfg = normalize_params(vars(args))
    except ValueError as exc:
        raise SystemExit(f"Invalid arguments: {exc}")
    if not PYSPARK_AVAILABLE:
        raise SystemExit("PySpark is required to run taxi_analysis.py (pip install pyspark).")
    spark = SparkSession.builder.appName(f"NYCTaxi-{cfg['run_id']}").getOrCreate()
    return run_analysis(spark, cfg)


if __name__ == "__main__":
    main()
