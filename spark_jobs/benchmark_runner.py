"""Manual performance benchmark module for Microsoft Fabric (OneLake).

Separate from the production analysis job (taxi_analysis.py). Run manually
from Fabric_Taxi_Benchmark.ipynb while no other notebook/job is using the
Spark pool. Writes Files/benchmarks/benchmark_results.json after each N round.

Recorded per round: requested/actual executors, fixed partition count, input
rows, groupBy rows, warm-up and timed run times, averages, speedup, efficiency.
"""
import json
import os
import time

try:
    import taxi_helpers
except ImportError:  # standalone script: add this folder to sys.path
    import os
    import sys
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import taxi_helpers

try:
    from pyspark import StorageLevel
    from pyspark.ml.feature import VectorAssembler
    from pyspark.ml.regression import LinearRegression
    from pyspark.sql import functions as F
    PYSPARK_AVAILABLE = True
except ImportError:  # allows stdlib-only tests of the pure helpers
    StorageLevel = VectorAssembler = LinearRegression = F = None
    PYSPARK_AVAILABLE = False

BENCHMARK_SCHEMA_VERSION = "1.0"
DEFAULT_EXECUTOR_COUNTS = (1, 2, 4, 8)
DEFAULT_PARTITIONS = 64
DEFAULT_TIMED_RUNS = 3
DEFAULT_WARMUP_RUNS = 1
DEFAULT_INPUT_PATH = "Files/inputs/yellow_tripdata_2024-01.parquet"
DEFAULT_OPTIMIZATION_MODE = "optimized"
VALID_OPTIMIZATION_MODES = ("baseline", "optimized")
DEFAULT_SHUFFLE_PARTITIONS = 32

DEFAULT_CLUSTER = {
    "workspace": "spark-project",
    "lakehouse": "taxi_lakehouse",
    "pool": "bench_small",
    "node_size": "Small",
    "vcpus": 4,
    "memory_gb": 32,
    "runtime": "Runtime 2.0 (Spark 4.1, Delta 4.2)",
}

DEFAULT_WORKLOAD = {
    "input_path": DEFAULT_INPUT_PATH,
    "input_rows": None,
    "partitions": DEFAULT_PARTITIONS,
    "partitions_fixed": True,
    "warmup_runs": DEFAULT_WARMUP_RUNS,
    "timed_runs": DEFAULT_TIMED_RUNS,
    "tasks": ["groupby", "ml"],
}


def parse_positive_int(value, label, minimum=1):
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError) as exc:
        raise ValueError(f"Invalid {label}: {value!r}") from exc
    if number < minimum:
        raise ValueError(f"{label} must be >= {minimum}, got {number}.")
    return number


def parse_executor_counts(value):
    if isinstance(value, (list, tuple)):
        tokens = [str(item).strip() for item in value if str(item).strip()]
    else:
        raw = str(value if value is not None else "").replace(";", ",").replace(" ", ",")
        tokens = [part.strip() for part in raw.split(",") if part.strip()]
    if not tokens:
        return list(DEFAULT_EXECUTOR_COUNTS)
    counts = []
    for token in tokens:
        counts.append(parse_positive_int(token, "executor count"))
    return sorted(set(counts))


def summarize_round(executors_requested, executors_actual, partitions, rows, runs):
    """Build one benchmark round record from timed runs."""
    if not runs:
        raise ValueError("At least one timed run is required.")
    normalized_runs = []
    for index, run in enumerate(runs, start=1):
        normalized_runs.append({
            "run": int(run.get("run", index)),
            "groupby_sec": round(float(run["groupby_sec"]), 3),
            "ml_sec": round(float(run["ml_sec"]), 3),
        })
    count = len(normalized_runs)
    avg_groupby = round(sum(r["groupby_sec"] for r in normalized_runs) / count, 3)
    avg_ml = round(sum(r["ml_sec"] for r in normalized_runs) / count, 3)
    return {
        "executors_requested": int(executors_requested),
        "executors_actual": int(executors_actual),
        "partitions": int(partitions),
        "rows": int(rows),
        "runs": normalized_runs,
        "avg_groupby_sec": avg_groupby,
        "avg_ml_sec": avg_ml,
    }


def compute_scaling(rounds):
    """Speedup = T1 / Tn and Efficiency = Speedup / N for each round."""
    by_n = {int(r["executors_requested"]): r for r in rounds}
    if 1 not in by_n:
        return []
    base = by_n[1]
    output = []
    for n in sorted(by_n):
        current = by_n[n]
        gb_speedup = round(base["avg_groupby_sec"] / current["avg_groupby_sec"], 4) if current["avg_groupby_sec"] else None
        ml_speedup = round(base["avg_ml_sec"] / current["avg_ml_sec"], 4) if current["avg_ml_sec"] else None
        output.append({
            "executors": n,
            "groupby_speedup": gb_speedup,
            "groupby_efficiency": round(gb_speedup / n, 4) if gb_speedup is not None else None,
            "ml_speedup": ml_speedup,
            "ml_efficiency": round(ml_speedup / n, 4) if ml_speedup is not None else None,
        })
    return output


def build_benchmark_payload(rounds, generated_at=None, cluster=None, workload=None, notes=None):
    payload = {
        "schema_version": BENCHMARK_SCHEMA_VERSION,
        "generated_at": generated_at or taxi_helpers.utc_now_iso(),
        "source": "manual_benchmark",
        "platform": "Microsoft Fabric",
        "cluster": {**DEFAULT_CLUSTER, **(cluster or {})},
        "workload": {**DEFAULT_WORKLOAD, **(workload or {})},
        "rounds": rounds,
        "scaling": compute_scaling(rounds),
    }
    if notes:
        payload["notes"] = notes
    return payload


def write_benchmark_json(path, payload):
    return taxi_helpers.write_json_file(path, payload)


def merge_rounds(existing_rounds, new_round):
    """Insert or replace a round matching executors_requested, sorted ascending."""
    by_n = {int(r["executors_requested"]): r for r in (existing_rounds or [])}
    by_n[int(new_round["executors_requested"])] = new_round
    return [by_n[n] for n in sorted(by_n)]


def parse_optimization_mode(value):
    mode = str(value if value is not None else DEFAULT_OPTIMIZATION_MODE).strip().lower()
    if not mode:
        return DEFAULT_OPTIMIZATION_MODE
    if mode not in VALID_OPTIMIZATION_MODES:
        raise ValueError(
            f"Invalid optimization_mode: {value!r}. Expected one of: "
            + ", ".join(VALID_OPTIMIZATION_MODES)
        )
    return mode


def apply_benchmark_spark_conf(spark, optimization_mode, shuffle_partitions):
    if optimization_mode != "optimized":
        return []
    settings = (
        ("spark.sql.shuffle.partitions", str(int(shuffle_partitions))),
        ("spark.sql.adaptive.enabled", "true"),
        ("spark.sql.adaptive.coalescePartitions.enabled", "false"),
        ("spark.sql.adaptive.localShuffleReader.enabled", "true"),
    )
    for key, val in settings:
        try:
            spark.conf.set(key, val)
        except Exception:
            pass
    return [
        f"shuffle_partitions={int(shuffle_partitions)}",
        "key_aligned_repartition(pickup_hour,PULocationID)",
        "memory_only_cache",
        "precast_double_features",
        "cached_ml_features_per_run",
        "lr_aggregation_depth=3",
    ]


def load_compatible_rounds(output_file, input_path, partitions, optimization_mode=None):
    """Load existing rounds if output_file matches the same input_path and partitions."""
    target = taxi_helpers.resolve_local_path(output_file)
    if not os.path.isfile(target):
        return []
    try:
        with open(target, "r", encoding="utf-8") as handle:
            existing = json.load(handle)
    except Exception:
        return []
    workload = existing.get("workload") or {}
    if workload.get("input_path") != str(input_path) or int(workload.get("partitions") or 0) != int(partitions):
        print(
            "Existing benchmark file uses a different input_path/partitions; "
            "starting fresh rounds list."
        )
        return []
    if optimization_mode is not None:
        existing_mode = str(workload.get("optimization_mode") or "baseline").strip().lower()
        if existing_mode != str(optimization_mode).strip().lower():
            print(
                f"Existing benchmark file uses optimization_mode={existing_mode!r} "
                f"(current={optimization_mode!r}); starting fresh rounds list."
            )
            return []
    return list(existing.get("rounds") or [])


def count_active_executors(spark):
    """Number of active executors excluding the driver (from the JVM status tracker)."""
    sc = spark.sparkContext
    return max(int(sc._jsc.sc().getExecutorMemoryStatus().size()) - 1, 0)


def wait_for_executors(spark, n, timeout=300, poll_seconds=10):
    """Trigger nodes until at least n executors are registered; returns actual count."""
    start = time.time()
    cur = count_active_executors(spark)
    while time.time() - start < timeout:
        spark.range(0, 50_000_000).count()
        cur = count_active_executors(spark)
        if cur >= n:
            return cur
        time.sleep(poll_seconds)
    print(f"Warning: requested {n} executors but only {cur} were active after {timeout}s.")
    return cur


def prepare_benchmark_df(spark, input_path, partitions, optimization_mode="optimized"):
    """Load the benchmark input and pin it to a fixed number of partitions."""
    raw = spark.read.parquet(str(input_path))
    required = (
        "tpep_pickup_datetime",
        "PULocationID",
        "DOLocationID",
        "passenger_count",
        "trip_distance",
        "fare_amount",
    )
    missing = [c for c in required if c not in raw.columns]
    if missing:
        raise ValueError("Benchmark input is missing required columns: " + ", ".join(missing))
    base_df = (
        raw.withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
        .withColumn("pickup_dow", F.dayofweek("tpep_pickup_datetime"))
        .select(
            "pickup_hour",
            "pickup_dow",
            "PULocationID",
            "DOLocationID",
            "passenger_count",
            "trip_distance",
            "fare_amount",
        )
        .dropna()
    )
    if optimization_mode == "optimized":
        typed_df = (
            base_df
            .withColumn("pickup_hour", F.col("pickup_hour").cast("int"))
            .withColumn("pickup_dow", F.col("pickup_dow").cast("int"))
            .withColumn("PULocationID", F.col("PULocationID").cast("int"))
            .withColumn("DOLocationID", F.col("DOLocationID").cast("int"))
            .withColumn("passenger_count", F.col("passenger_count").cast("double"))
            .withColumn("trip_distance", F.col("trip_distance").cast("double"))
            .withColumn("fare_amount", F.col("fare_amount").cast("double"))
            .repartition(int(partitions), "pickup_hour", "PULocationID")
        )
        if StorageLevel is not None:
            return typed_df.persist(StorageLevel.MEMORY_ONLY)
        return typed_df.cache()
    return base_df.repartition(int(partitions)).cache()


def run_groupby_task(df_clean):
    agg_df = (
        df_clean.groupBy("pickup_hour", "PULocationID")
        .agg(
            F.count("*").alias("trip_count"),
            F.avg("trip_distance").alias("avg_distance"),
            F.avg("fare_amount").alias("avg_fare"),
        )
    )
    return agg_df.count()


def run_ml_task(df_clean, optimization_mode="optimized"):
    assembler = VectorAssembler(
        inputCols=["pickup_hour", "pickup_dow", "PULocationID", "DOLocationID", "passenger_count", "trip_distance"],
        outputCol="features",
        handleInvalid="skip",
    )
    feat_df = assembler.transform(df_clean).select("features", F.col("fare_amount").alias("label"))
    if optimization_mode == "optimized":
        if StorageLevel is not None:
            feat_df = feat_df.persist(StorageLevel.MEMORY_ONLY)
        else:
            feat_df = feat_df.cache()
        try:
            lr = LinearRegression(
                featuresCol="features",
                labelCol="label",
                maxIter=15,
                regParam=0.1,
                aggregationDepth=3,
            )
            model = lr.fit(feat_df)
            return float(model.coefficients[0])
        finally:
            try:
                feat_df.unpersist()
            except Exception:
                pass
    lr = LinearRegression(featuresCol="features", labelCol="label", maxIter=15, regParam=0.1)
    model = lr.fit(feat_df)
    return float(model.coefficients[0])


def _param_get(params, key, default=None):
    if params is None:
        return default
    if isinstance(params, dict):
        return params.get(key, default)
    return getattr(params, key, default)


def run_benchmark(spark, params=None):
    """Manual benchmark: for each requested N, wait for executors and time both tasks."""
    if not PYSPARK_AVAILABLE:
        raise RuntimeError("PySpark is required to run the benchmark.")
    input_path = str(_param_get(params, "input_path", DEFAULT_INPUT_PATH) or DEFAULT_INPUT_PATH)
    partitions = parse_positive_int(_param_get(params, "partitions", DEFAULT_PARTITIONS), "partitions")
    executor_counts = parse_executor_counts(_param_get(params, "executor_counts", "1,2,4,8"))
    timed_runs = parse_positive_int(_param_get(params, "timed_runs", DEFAULT_TIMED_RUNS), "timed_runs")
    warmup_runs = parse_positive_int(_param_get(params, "warmup_runs", DEFAULT_WARMUP_RUNS), "warmup_runs", minimum=0)
    output_file = str(_param_get(params, "output_file", taxi_helpers.BENCHMARK_FILE) or taxi_helpers.BENCHMARK_FILE)
    if not output_file.startswith("Files/") and not output_file.startswith("/"):
        raise ValueError("output_file must start with 'Files/' (for example Files/benchmarks/benchmark_results.json).")
    append_mode = taxi_helpers.parse_bool(_param_get(params, "append", True), default=True)
    optimization_mode = parse_optimization_mode(_param_get(params, "optimization_mode", DEFAULT_OPTIMIZATION_MODE))
    shuffle_partitions = parse_positive_int(
        _param_get(params, "shuffle_partitions", DEFAULT_SHUFFLE_PARTITIONS),
        "shuffle_partitions",
    )
    applied_opts = apply_benchmark_spark_conf(spark, optimization_mode, shuffle_partitions)

    df_clean = None
    rounds = (
        load_compatible_rounds(output_file, input_path, partitions, optimization_mode=optimization_mode)
        if append_mode
        else []
    )
    try:
        df_clean = prepare_benchmark_df(spark, input_path, partitions, optimization_mode=optimization_mode)
        input_rows = int(df_clean.count())
        actual_partitions = int(df_clean.rdd.getNumPartitions())
        if actual_partitions != partitions:
            raise RuntimeError(
                f"Partition count changed to {actual_partitions}; benchmark requires fixed partitions ({partitions})."
            )
        print(
            f"Benchmark input: {input_path} | input_rows={input_rows} | "
            f"fixed partitions={actual_partitions} | mode={optimization_mode} | "
            f"shuffle_partitions={shuffle_partitions}"
        )

        cluster = {
            **DEFAULT_CLUSTER,
            "spark_version": str(spark.version),
        }
        workload = {
            "input_path": input_path,
            "input_rows": input_rows,
            "partitions": partitions,
            "partitions_fixed": True,
            "warmup_runs": warmup_runs,
            "timed_runs": timed_runs,
            "tasks": ["groupby", "ml"],
            "optimization_mode": optimization_mode,
            "shuffle_partitions": shuffle_partitions,
            "optimizations": applied_opts,
        }

        for n in executor_counts:
            wait_for_executors(spark, n)
            for _ in range(warmup_runs):
                run_groupby_task(df_clean)
                run_ml_task(df_clean, optimization_mode=optimization_mode)
            executors_actual = count_active_executors(spark)

            runs = []
            rows = 0
            for i in range(1, timed_runs + 1):
                t0 = time.perf_counter()
                rows = run_groupby_task(df_clean)
                t1 = time.perf_counter()
                m0 = time.perf_counter()
                _coef = run_ml_task(df_clean, optimization_mode=optimization_mode)
                t2 = time.perf_counter()
                groupby_sec = round(t1 - t0, 3)
                ml_sec = round(t2 - m0, 3)
                runs.append({"run": i, "groupby_sec": groupby_sec, "ml_sec": ml_sec})
                print(
                    f"[N={n}] Run {i} groupBy={groupby_sec:.3f}s (rows={rows}) | ML={ml_sec:.3f}s "
                    f"(actual executors={executors_actual})"
                )

            record = summarize_round(n, executors_actual, actual_partitions, rows, runs)
            rounds = merge_rounds(rounds, record)
            payload = build_benchmark_payload(rounds, cluster=cluster, workload=workload)
            write_benchmark_json(output_file, payload)
            print(
                f"=== Summary N={n} === Avg groupBy: {record['avg_groupby_sec']:.3f}s | "
                f"Avg ML: {record['avg_ml_sec']:.3f}s | executors actual: {executors_actual}/{n} | "
                f"partitions: {actual_partitions} | rows: {rows} -> saved {output_file}"
            )

        final_payload = build_benchmark_payload(rounds, cluster=cluster, workload=workload)
        write_benchmark_json(output_file, final_payload)
        for row in final_payload["scaling"]:
            print(
                f"N={row['executors']} | groupBy Speedup={row['groupby_speedup']} Efficiency={row['groupby_efficiency']} | "
                f"ML Speedup={row['ml_speedup']} Efficiency={row['ml_efficiency']}"
            )
        return final_payload
    finally:
        if df_clean is not None:
            try:
                df_clean.unpersist()
            except Exception:
                pass
