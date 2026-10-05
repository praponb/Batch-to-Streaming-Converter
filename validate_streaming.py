"""Validate generated streaming code by running it through real Flink / Spark planners.

Runs in .venv-validate (Python 3.11 + apache-flink 1.20 + pyspark), separate from the MLX venv.

  Flink SQL : CREATE TABLE statements are executed with their connector swapped to 'datagen';
              SELECT / INSERT statements are planned with EXPLAIN (catches syntax, watermark,
              window TVF, deduplication and temporal-join errors).
  PySpark   : the code is executed against a local SparkSession with Kafka swapped for the
              'rate' source and every sink swapped for 'noop'; the streaming query is started
              so Spark's analyzer and unsupported-operation checks run.

Usage:
  .venv-validate/bin/python validate_streaming.py cases.json [results.json]
  cases.json = [{"id": ..., "target": "flink" | "pyspark", "output": "<model output>",
                 "tables": {"dim_x": "k STRING, a STRING"}}]   # tables: static tables for PySpark
"""
import json
import os
import re
import sys
import tempfile
import time

os.environ.setdefault("JAVA_HOME", "/opt/homebrew/opt/openjdk@17")
# Spark's Python workers must use the same interpreter as the driver
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

FENCE_RE = re.compile(r"```(?:\w+)?\n(.*?)(?:```|$)", re.S)


def extract_code(text):
    m = FENCE_RE.search(text)
    return (m.group(1) if m else text).strip()


ERROR_CLASS_RE = re.compile(r"\[[A-Z][A-Z0-9_.]{3,}\]")


def first_line(msg, limit=300):
    """Pick the most informative line from a (possibly Java) error message."""
    lines = [l.strip() for l in str(msg).strip().splitlines() if l.strip()]
    lines = [l for l in lines if not l.startswith(("Traceback", "at ", "File ", "An error occurred while calling"))]
    for pattern in (ERROR_CLASS_RE, re.compile(r"(Exception|Error):")):
        for line in lines:
            if pattern.search(line):
                return line[:limit]
    return (lines[0] if lines else str(msg))[:limit]


# ----------------------------------------------------------------------
# Flink
# ----------------------------------------------------------------------

_flink_settings = None


def split_sql(code):
    code = "\n".join(line for line in code.splitlines() if not line.strip().startswith("--"))
    return [s.strip() for s in code.split(";") if s.strip()]


def validate_flink(code):
    global _flink_settings
    from pyflink.table import EnvironmentSettings, TableEnvironment

    if _flink_settings is None:
        _flink_settings = EnvironmentSettings.in_streaming_mode()
    t_env = TableEnvironment.create(_flink_settings)

    statements = split_sql(code)
    if not statements:
        return "no SQL statements found"
    queries = 0
    for stmt in statements:
        head = stmt.lstrip().upper()
        try:
            if re.match(r"CREATE\s+(TEMPORARY\s+)?TABLE", head):
                stmt = re.sub(r"\)\s*WITH\s*\(.*\)\s*$", ") WITH ('connector' = 'datagen')", stmt, flags=re.S | re.I)
                t_env.execute_sql(stmt)
            elif head.startswith(("SELECT", "INSERT", "WITH")):
                t_env.explain_sql(stmt)
                queries += 1
            elif head.startswith("SET"):
                continue
            else:
                t_env.execute_sql(stmt)
        except Exception as e:  # noqa: BLE001 — report the planner's message
            return f"{first_line(e)}  [statement: {first_line(stmt, 80)}]"
    if queries == 0:
        return "no SELECT / INSERT query"
    return None


# ----------------------------------------------------------------------
# PySpark
# ----------------------------------------------------------------------

_spark = None


def get_spark():
    global _spark
    if _spark is None:
        from pyspark.sql import SparkSession
        _spark = (SparkSession.builder.master("local[1]").appName("validate")
                  .config("spark.ui.enabled", "false")
                  .config("spark.sql.shuffle.partitions", "1")
                  .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def validate_pyspark(code, tables):
    from pyspark.sql import DataFrame
    from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

    spark = get_spark()
    for name, schema in (tables or {}).items():
        spark.createDataFrame([], schema).createOrReplaceTempView(name)

    if re.search(r"\.format\(['\"](parquet|delta|csv|json|orc)['\"]\)", code) and \
            re.search(r"outputMode\(['\"](complete|update)['\"]\)", code):
        return "file sinks only support outputMode('append')"

    run_code = re.sub(r"\.format\((['\"])kafka\1\)", ".format('rate')", code)
    started = []
    orig_start = DataStreamWriter.start
    orig_await = StreamingQuery.awaitTermination

    def fake_start(self, path=None, format=None, outputMode=None, partitionBy=None, queryName=None, **options):
        if outputMode:
            self.outputMode(outputMode)
        q = orig_start(self.format("noop").option("checkpointLocation", tempfile.mkdtemp()))
        started.append(q)
        return q

    DataStreamWriter.start = fake_start
    StreamingQuery.awaitTermination = lambda self, timeout=None: None
    try:
        # `spark` is predefined, as in notebooks, so snippets without a SparkSession are not penalised
        namespace = {"__name__": "__validate__", "spark": spark}
        try:
            exec(compile(run_code, "<generated>", "exec"), namespace)
            if not started:
                streams = [v for v in namespace.values() if isinstance(v, DataFrame) and v.isStreaming]
                if not streams:
                    return "no streaming DataFrame or query was created"
                started.append(fake_start(streams[-1].writeStream.outputMode("append")))
            time.sleep(3)
            for q in started:
                if q.exception() is not None:
                    return first_line(q.exception())
        except Exception as e:  # noqa: BLE001
            return first_line(e)
        return None
    finally:
        for q in started:
            try:
                q.stop()
            except Exception:  # noqa: BLE001
                pass
        DataStreamWriter.start = orig_start
        StreamingQuery.awaitTermination = orig_await
        for name in (tables or {}):
            spark.catalog.dropTempView(name)


def validate_case(case):
    code = extract_code(case["output"])
    if case["target"] == "flink":
        error = validate_flink(code)
    elif case["target"] == "pyspark":
        error = validate_pyspark(code, case.get("tables"))
    else:
        error = f"unknown target {case['target']}"
    return {"id": case["id"], "valid": error is None, "error": error}


def main():
    cases = json.load(open(sys.argv[1]))
    results = []
    for case in cases:
        r = validate_case(case)
        results.append(r)
        print(f"{'VALID  ' if r['valid'] else 'INVALID'} {r['id']}" + (f"  -> {r['error']}" if r["error"] else ""),
              file=sys.stderr, flush=True)
    out = json.dumps(results, indent=2)
    if len(sys.argv) > 2:
        open(sys.argv[2], "w").write(out)
    else:
        print(out)


if __name__ == "__main__":
    main()
