"""Minimal stand-ins for pyspark / oracledb / oci / office365 so the real PROD framework (1.1) and every PROD job
version import and run locally.

Semantics copied from PySpark 3.5 where they matter: SparkContext.getConf() returns a copy; SparkContext._conf is
the live configuration; setJobGroup / setLocalProperty are thread-local.
"""
import sys
import threading
import types


class SparkConf:
    def __init__(self, loadDefaults=True, _jvm=None, _jconf=None):
        self._values = {}

    def set(self, key, value):
        self._values[key] = str(value)
        return self

    def setAll(self, pairs):
        for k, v in pairs:
            self.set(k, v)
        return self

    def get(self, key, defaultValue=None):
        return self._values.get(key, defaultValue)

    def getAll(self):
        return list(self._values.items())


class _Log4j:
    def __init__(self):
        self.lines = []

    def getLogger(self, _):
        return self

    def info(self, m):
        self.lines.append(("INFO", m))

    def warn(self, m):
        self.lines.append(("WARN", m))

    def error(self, m):
        self.lines.append(("ERROR", m))


class SparkContext:
    def __init__(self, base_conf):
        self._conf = SparkConf().setAll(base_conf.items())
        self.applicationId = "spark-app-1"
        self.local = threading.local()
        self.job_groups = []
        self.cancel_calls = []

    def getConf(self):
        return SparkConf().setAll(self._conf.getAll())

    def setJobGroup(self, group, description, interruptOnCancel=False):
        self.local.group = group
        self.job_groups.append(group)

    def cancelJobGroup(self, group):
        # Spark cancels the group's active jobs; the step's next action then fails (see FakeStep.prepare_data)
        self.cancel_calls.append(group)

    def setLocalProperty(self, key, value):
        setattr(self.local, key.replace(".", "_"), value)


class SparkSession:
    _instance = None
    base_conf = {}

    def __init__(self):
        self.sparkContext = SparkContext(SparkSession.base_conf)
        log4j = _Log4j()
        self.log4j = log4j
        self._jvm = types.SimpleNamespace(org=types.SimpleNamespace(apache=types.SimpleNamespace(
            log4j=types.SimpleNamespace(LogManager=log4j))))
        self.stopped = 0

    def createDataFrame(self, data, schema):
        return ("DF", data)

    def stop(self):
        self.stopped += 1

    class _Builder:
        def appName(self, _):
            return self

        def enableHiveSupport(self):
            return self

        def config(self, **_):
            return self

        def getOrCreate(self):
            if SparkSession._instance is None:
                SparkSession._instance = SparkSession()
            return SparkSession._instance

    builder = _Builder()


class SparkFiles:
    files = {}

    @staticmethod
    def get(name):
        return SparkFiles.files[name]


class StructType:
    def __init__(self, fields=None):
        self.fields = fields or []


class AnalysisException(Exception):
    pass


def _module(name, **names):
    module = types.ModuleType(name)
    for key, value in names.items():
        setattr(module, key, value)
    return module


def install():
    pyspark = types.ModuleType("pyspark")
    pyspark.SparkConf = SparkConf
    pyspark.SparkFiles = SparkFiles
    sql = types.ModuleType("pyspark.sql")
    sql.SparkSession = SparkSession
    sql.DataFrame = object
    sql.Row = dict
    functions = types.ModuleType("pyspark.sql.functions")
    functions.__getattr__ = lambda name: (lambda *a, **k: (name, a))
    sql.functions = functions
    types_mod = types.ModuleType("pyspark.sql.types")
    types_mod.StructType = StructType
    for name in ("StructField", "StringType", "IntegerType", "BooleanType", "DoubleType", "LongType"):
        setattr(types_mod, name, type(name, (), {"__init__": lambda self, *a, **k: None}))
    utils = types.ModuleType("pyspark.sql.utils")
    utils.AnalysisException = AnalysisException
    pyspark.sql = sql
    sys.modules.update({
        "pyspark": pyspark, "pyspark.sql": sql, "pyspark.sql.functions": functions,
        "pyspark.sql.types": types_mod, "pyspark.sql.utils": utils,
    })

    oracledb = types.ModuleType("oracledb")
    oracledb.Error = type("OracleError", (Exception,), {})
    oci = types.ModuleType("oci")
    oci.BaseClient = object
    sys.modules.update({"oracledb": oracledb, "oci": oci})

    # SharePoint client imported by framework 1.1 (EdpSparkService) and ingestion_job-2.1.0 at module level
    stub = lambda name: type(name, (), {})  # noqa: E731
    sys.modules.update({
        "office365": _module("office365"),
        "office365.sharepoint": _module("office365.sharepoint"),
        "office365.sharepoint.client_context": _module(
            "office365.sharepoint.client_context", ClientContext=stub("ClientContext"),
            UserCredential=stub("UserCredential"), AuthenticationContext=stub("AuthenticationContext")),
        "office365.sharepoint.files": _module("office365.sharepoint.files"),
        "office365.sharepoint.files.system_object_type": _module(
            "office365.sharepoint.files.system_object_type", FileSystemObjectType=stub("FileSystemObjectType")),
        "office365.sharepoint.lists": _module("office365.sharepoint.lists"),
        "office365.sharepoint.lists.list": _module("office365.sharepoint.lists.list", List=stub("List")),
    })


def reset_session(base_conf):
    SparkSession._instance = None
    SparkSession.base_conf = dict(base_conf)
