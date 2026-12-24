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


TAXI_ZONE_NAMES = {
    1: "Newark Airport",
    2: "Jamaica Bay",
    3: "Allerton/Pelham Gardens",
    4: "Alphabet City",
    5: "Arden Heights",
    6: "Arrochar/Fort Wadsworth",
    7: "Astoria",
    8: "Astoria Park",
    9: "Auburndale",
    10: "Baisley Park",
    11: "Bath Beach",
    12: "Battery Park",
    13: "Battery Park City",
    14: "Bay Ridge",
    15: "Bay Terrace/Fort Totten",
    16: "Bayside",
    17: "Bedford",
    18: "Bedford Park",
    19: "Bellerose",
    20: "Belmont",
    21: "Bensonhurst East",
    22: "Bensonhurst West",
    23: "Bloomfield/Emerson Hill",
    24: "Bloomingdale",
    25: "Boerum Hill",
    26: "Borough Park",
    27: "Breezy Point/Fort Tilden/Riis Beach",
    28: "Briarwood/Jamaica Hills",
    29: "Brighton Beach",
    30: "Broad Channel",
    31: "Bronx Park",
    32: "Bronxdale",
    33: "Brooklyn Heights",
    34: "Brooklyn Navy Yard",
    35: "Brownsville",
    36: "Bushwick North",
    37: "Bushwick South",
    38: "Cambria Heights",
    39: "Canarsie",
    40: "Carroll Gardens",
    41: "Central Harlem",
    42: "Central Harlem North",
    43: "Central Park",
    44: "Charleston/Tottenville",
    45: "Chinatown",
    46: "City Island",
    47: "Claremont/Bathgate",
    48: "Clinton East",
    49: "Clinton Hill",
    50: "Clinton West",
    51: "Co-Op City",
    52: "Cobble Hill",
    53: "College Point",
    54: "Columbia Street",
    55: "Coney Island",
    56: "Corona",
    57: "Corona",
    58: "Country Club",
    59: "Crotona Park",
    60: "Crotona Park East",
    61: "Crown Heights North",
    62: "Crown Heights South",
    63: "Cypress Hills",
    64: "Douglaston",
    65: "Downtown Brooklyn/MetroTech",
    66: "DUMBO/Vinegar Hill",
    67: "Dyker Heights",
    68: "East Chelsea",
    69: "East Concourse/Concourse Village",
    70: "East Elmhurst",
    71: "East Flatbush/Farragut",
    72: "East Flatbush/Remsen Village",
    73: "East Flushing",
    74: "East Harlem North",
    75: "East Harlem South",
    76: "East New York",
    77: "East New York/Pennsylvania Avenue",
    78: "East Tremont",
    79: "East Village",
    80: "East Williamsburg",
    81: "Eastchester",
    82: "Elmhurst",
    83: "Elmhurst/Maspeth",
    84: "Eltingville/Annadale/Prince's Bay",
    85: "Erasmus",
    86: "Far Rockaway",
    87: "Financial District North",
    88: "Financial District South",
    89: "Flatbush/Ditmas Park",
    90: "Flatiron",
    91: "Flatlands",
    92: "Flushing",
    93: "Flushing Meadows-Corona Park",
    94: "Fordham South",
    95: "Forest Hills",
    96: "Forest Park/Highland Park",
    97: "Fort Greene",
    98: "Fresh Meadows",
    99: "Freshkills Park",
    100: "Garment District",
    101: "Glen Oaks",
    102: "Glendale",
    103: "Governor's Island/Ellis Island/Liberty Island",
    104: "Governor's Island/Ellis Island/Liberty Island",
    105: "Governor's Island/Ellis Island/Liberty Island",
    106: "Gowanus",
    107: "Gramercy",
    108: "Gravesend",
    109: "Great Kills",
    110: "Great Kills Park",
    111: "Green-Wood Cemetery",
    112: "Greenpoint",
    113: "Greenwich Village North",
    114: "Greenwich Village South",
    115: "Grymes Hill/Clifton",
    116: "Hamilton Heights",
    117: "Hammels/Arverne",
    118: "Heartland Village/Todt Hill",
    119: "Highbridge",
    120: "Highbridge Park",
    121: "Hillcrest/Pomonok",
    122: "Hollis",
    123: "Homecrest",
    124: "Howard Beach",
    125: "Hudson Sq",
    126: "Hunts Point",
    127: "Inwood",
    128: "Inwood Hill Park",
    129: "Jackson Heights",
    130: "Jamaica",
    131: "Jamaica Estates",
    132: "JFK Airport",
    133: "Kensington",
    134: "Kew Gardens",
    135: "Kew Gardens Hills",
    136: "Kingsbridge Heights",
    137: "Kips Bay",
    138: "LaGuardia Airport",
    139: "Laurelton",
    140: "Lenox Hill East",
    141: "Lenox Hill West",
    142: "Lincoln Square East",
    143: "Lincoln Square West",
    144: "Little Italy/NoLiTa",
    145: "Long Island City/Hunters Point",
    146: "Long Island City/Queens Plaza",
    147: "Longwood",
    148: "Lower East Side",
    149: "Madison",
    150: "Manhattan Beach",
    151: "Manhattan Valley",
    152: "Manhattanville",
    153: "Marble Hill",
    154: "Marine Park/Floyd Bennett Field",
    155: "Marine Park/Mill Basin",
    156: "Mariners Harbor",
    157: "Maspeth",
    158: "Meatpacking/West Village West",
    159: "Melrose South",
    160: "Middle Village",
    161: "Midtown Center",
    162: "Midtown East",
    163: "Midtown North",
    164: "Midtown South",
    165: "Midwood",
    166: "Morningside Heights",
    167: "Morrisania/Melrose",
    168: "Mott Haven/Port Morris",
    169: "Mount Hope",
    170: "Murray Hill",
    171: "Murray Hill-Queens",
    172: "New Dorp/Midland Beach",
    173: "North Corona",
    174: "Norwood",
    175: "Oakland Gardens",
    176: "Oakwood",
    177: "Ocean Hill",
    178: "Ocean Parkway South",
    179: "Old Astoria",
    180: "Ozone Park",
    181: "Park Slope",
    182: "Parkchester",
    183: "Pelham Bay",
    184: "Pelham Bay Park",
    185: "Pelham Parkway",
    186: "Penn Station/Madison Sq West",
    187: "Port Richmond",
    188: "Prospect-Lefferts Gardens",
    189: "Prospect Heights",
    190: "Prospect Park",
    191: "Queens Village",
    192: "Queensboro Hill",
    193: "Queensbridge/Ravenswood",
    194: "Randalls Island",
    195: "Red Hook",
    196: "Rego Park",
    197: "Richmond Hill",
    198: "Ridgewood",
    199: "Rikers Island",
    200: "Riverdale/North Riverdale/Fieldston",
    201: "Rockaway Park",
    202: "Roosevelt Island",
    203: "Rosedale",
    204: "Rossville/Woodrow",
    205: "Saint Albans",
    206: "Saint George/New Brighton",
    207: "Saint Michaels Cemetery/Woodside",
    208: "Schuylerville/Edgewater Park",
    209: "Seaport",
    210: "Sheepshead Bay",
    211: "SoHo",
    212: "Soundview/Bruckner",
    213: "Soundview/Castle Hill",
    214: "South Beach/Dongan Hills",
    215: "South Jamaica",
    216: "South Ozone Park",
    217: "South Williamsburg",
    218: "Springfield Gardens North",
    219: "Springfield Gardens South",
    220: "Spuyten Duyvil/Kingsbridge",
    221: "Stapleton",
    222: "Starrett City",
    223: "Steinway",
    224: "Stuy Town/Peter Cooper Village",
    225: "Stuyvesant Heights",
    226: "Sunnyside",
    227: "Sunset Park East",
    228: "Sunset Park West",
    229: "Sutton Place/Turtle Bay North",
    230: "Times Sq/Theatre District",
    231: "TriBeCa/Civic Center",
    232: "Two Bridges/Seward Park",
    233: "UN/Turtle Bay South",
    234: "Union Sq",
    235: "University Heights/Morris Heights",
    236: "Upper East Side North",
    237: "Upper East Side South",
    238: "Upper West Side North",
    239: "Upper West Side South",
    240: "Van Cortlandt Park",
    241: "Van Cortlandt Village",
    242: "Van Nest/Morris Park",
    243: "Washington Heights North",
    244: "Washington Heights South",
    245: "West Brighton",
    246: "West Chelsea/Hudson Yards",
    247: "West Concourse",
    248: "West Farms/Bronx River",
    249: "West Village",
    250: "Westchester Village/Unionport",
    251: "Westerleigh",
    252: "Whitestone",
    253: "Willets Point",
    254: "Williamsbridge/Olinville",
    255: "Williamsburg (North Side)",
    256: "Williamsburg (South Side)",
    257: "Windsor Terrace",
    258: "Woodhaven",
    259: "Woodlawn/Wakefield",
    260: "Woodside",
    261: "World Trade Center",
    262: "Yorkville East",
    263: "Yorkville West",
    264: "N/A",
    265: "Outside of NYC",
}

def get_zone_name(zone_id):
    """Return the official NYC TLC zone name for a LocationID, or None if unknown."""
    if zone_id is None or isinstance(zone_id, bool):
        return None
    try:
        key = int(zone_id)
    except (TypeError, ValueError):
        return None
    return TAXI_ZONE_NAMES.get(key)
