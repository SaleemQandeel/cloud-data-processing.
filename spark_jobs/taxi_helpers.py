import json
import os
import posixpath
import re
from datetime import datetime, timezone

WEEKDAY_NAMES = {
    1: "Mon",
    2: "Tue",
    3: "Wed",
    4: "Thu",
    5: "Fri",
    6: "Sat",
    7: "Sun",
}

MONTH_RE = re.compile(r"^\d{4}-\d{2}$")
RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

# One independent JSON output file is written for every task in this tuple.
TASK_NAMES = (
    "data_prep",
    "overview",
    "time_aggregation",
    "top_zones",
    "feature_correlation",
    "linear_regression",
    "kmeans",
)

# Live storage layout inside the Fabric Lakehouse (relative to the lakehouse root).
LAKEHOUSE_MOUNT_ROOT = "/lakehouse/default"
INPUTS_DIR = "Files/inputs"
OUTPUTS_DIR = "Files/outputs"
BENCHMARK_DIR = "Files/benchmarks"
BENCHMARK_FILE = "Files/benchmarks/benchmark_results.json"
RESULT_FILE_NAME = "result.json"
TASKS_SUBDIR = "tasks"

# Data-preparation operations a notebook caller may select in `operations`.
OPERATION_TOKENS = (
    "drop_missing",
    "fill_mean",
    "drop_duplicates",
    "sanity_filter",
    "month_filter",
    "filter_expr",
)


def parse_months(months_str):
    if not months_str:
        return []
    result = []
    for part in str(months_str).split(","):
        item = part.strip()
        if MONTH_RE.match(item):
            result.append(item)
    return result


def parse_months_strict(months_str):
    """Parse comma-separated YYYY-MM values; empty means all months; invalid raises."""
    raw = "" if months_str is None else str(months_str).strip()
    if not raw:
        return []
    tokens = [part.strip() for part in raw.split(",") if part.strip()]
    invalid = [token for token in tokens if not MONTH_RE.match(token)]
    if invalid:
        raise ValueError(
            "Invalid months value(s): "
            + ", ".join(invalid)
            + ". Expected YYYY-MM (comma-separated)."
        )
    return tokens


def parse_bool(value, default=False):
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return bool(value)
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "y", "on"):
        return True
    if text in ("0", "false", "no", "n", "off", ""):
        return False
    raise ValueError(f"Invalid boolean value: {value!r} (use true/false).")


def parse_operations(operations):
    """Return selected prep operation tokens, or None meaning 'all/auto'."""
    if operations is None:
        return None
    if isinstance(operations, (list, tuple, set)):
        tokens = [str(item).strip() for item in operations if str(item).strip()]
    else:
        raw = str(operations).strip()
        if not raw or raw.lower() == "all":
            return None
        tokens = [part.strip() for part in raw.replace(";", ",").split(",") if part.strip()]
    if not tokens:
        return None
    invalid = [token for token in tokens if token not in OPERATION_TOKENS]
    if invalid:
        raise ValueError(
            "Invalid operations value(s): "
            + ", ".join(invalid)
            + ". Allowed: all, "
            + ", ".join(OPERATION_TOKENS)
        )
    return tuple(dict.fromkeys(tokens))


def validate_run_id(run_id):
    value = str(run_id or "").strip()
    if not value or len(value) > 80 or not RUN_ID_RE.match(value) or ".." in value:
        raise ValueError(
            "Invalid run_id: expected 1-80 characters of letters, digits, '.', '_' or '-' "
            "(no slashes or '..')."
        )
    return value


def _normalize_relative_path(raw, label):
    text = str(raw).strip().replace("\\", "/").rstrip("/")
    if not text:
        raise ValueError(f"{label} must not be empty.")
    if text.startswith("/"):
        raise ValueError(
            f"{label} must be relative to the Lakehouse root and start with 'Files/' "
            f"(for example Files/outputs/<run_id>), got {raw!r}."
        )
    parts = [part for part in text.split("/") if part and part != "."]
    if any(part == ".." for part in parts):
        raise ValueError(f"{label} must not contain '..': {raw!r}")
    if not parts or parts[0] != "Files":
        raise ValueError(
            f"{label} must be relative to the Lakehouse root and start with 'Files/' "
            f"(for example Files/outputs/<run_id>), got {raw!r}."
        )
    return "/".join(parts)


def normalize_output_dir(run_id, output_dir=""):
    """Return the run output directory, defaulting to Files/outputs/<run_id>."""
    safe_run_id = validate_run_id(run_id)
    raw = ("" if output_dir is None else str(output_dir)).strip()
    if not raw:
        return f"{OUTPUTS_DIR}/{safe_run_id}"
    return _normalize_relative_path(raw, "output_dir")


def output_relative_paths(run_id, output_dir=""):
    """All paths written by one analysis run, relative to the Lakehouse root."""
    out_dir = normalize_output_dir(run_id, output_dir)
    return {
        "output_dir": out_dir,
        "result_file": f"{out_dir}/{RESULT_FILE_NAME}",
        "task_files": {name: f"{out_dir}/{TASKS_SUBDIR}/{name}.json" for name in TASK_NAMES},
    }


def task_output_path(run_id, task_name, output_dir=""):
    if task_name not in TASK_NAMES:
        raise ValueError(f"Unknown task name: {task_name!r}")
    paths = output_relative_paths(run_id, output_dir)
    return paths["task_files"][task_name]


def task_output_files(run_id, output_dir=""):
    """Map every task name to its Lakehouse-relative JSON path."""
    return output_relative_paths(run_id, output_dir)["task_files"]


def resolve_local_path(path):
    """Map a Lakehouse-relative Files/... path to the notebook mount when available."""
    text = str(path).strip().replace("\\", "/")
    if text.startswith("file://"):
        text = text[len("file://"):]
    if text == "Files" or text.startswith("Files/"):
        mount_files = os.path.join(LAKEHOUSE_MOUNT_ROOT, "Files")
        if os.path.isdir(mount_files):
            return os.path.join(LAKEHOUSE_MOUNT_ROOT, text)
        return text
    return text


def write_json_file(path, payload, indent=2):
    """Write one UTF-8 JSON file (strict: no NaN/Infinity) and return its path."""
    target = resolve_local_path(path)
    parent = os.path.dirname(target)
    if parent:
        os.makedirs(parent, exist_ok=True)
    text = json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=indent)
    with open(target, "w", encoding="utf-8", newline="\n") as handle:
        handle.write(text)
        handle.write("\n")
    return target


def utc_now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_task_envelope(run_id, task_name, generated_at, output):
    if task_name not in TASK_NAMES:
        raise ValueError(f"Unknown task name: {task_name!r}")
    return {
        "schema_version": "1.0",
        "job_id": run_id,
        "task": task_name,
        "generated_at": generated_at,
        "output": output,
    }


def split_task_outputs(result):
    """Split the full contract result into one output per task."""
    required = ("data_prep", "overview", "by_hour", "by_weekday", "top_zones", "models")
    missing = [key for key in required if key not in result]
    models = result.get("models") or {}
    missing += [f"models.{key}" for key in ("linear_regression", "kmeans") if key not in models]
    if missing:
        raise ValueError(
            "Result is missing sections required for task outputs: " + ", ".join(missing)
        )
    return {
        "data_prep": result["data_prep"],
        "overview": result["overview"],
        "time_aggregation": {
            "by_hour": result["by_hour"],
            "by_weekday": result["by_weekday"],
        },
        "top_zones": result["top_zones"],
        "feature_correlation": result.get("feature_correlations") or [],
        "linear_regression": models["linear_regression"],
        "kmeans": models["kmeans"],
    }


def fill_missing_hours(rows):
    by_hour = {int(r["hour"]): r for r in rows}
    output = []
    for h in range(24):
        if h in by_hour:
            output.append({
                "hour": h,
                "trips": int(by_hour[h]["trips"]),
                "avg_fare": round(float(by_hour[h]["avg_fare"]), 2),
            })
        else:
            output.append({"hour": h, "trips": 0, "avg_fare": 0.0})
    return output


def fill_missing_weekdays(rows):
    by_day = {int(r["weekday"]): r for r in rows}
    output = []
    for w in range(1, 8):
        if w in by_day:
            output.append({
                "weekday": w,
                "name": WEEKDAY_NAMES[w],
                "trips": int(by_day[w]["trips"]),
                "avg_fare": round(float(by_day[w]["avg_fare"]), 2),
            })
        else:
            output.append({"weekday": w, "name": WEEKDAY_NAMES[w], "trips": 0, "avg_fare": 0.0})
    return output
