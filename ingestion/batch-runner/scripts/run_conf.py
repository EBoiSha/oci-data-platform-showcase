"""Run-level Spark settings submitted with every batch test run (imported by batch_test.py and the Spark 3.5 tests).

Same values the DI tasks apply to every PROD EDPSPARK run today.
spark.dataflow.* are OCI Data Flow settings; the others are Apache Spark 3.5 settings.
"""
RUN_CONF = {
    "spark.dataflow.acquireQuotaTimeout": "1h",
    "spark.dataflow.dynamicAllocation.quotaPolicy": "min",
    "spark.dynamicAllocation.enabled": "true",
    "spark.dynamicAllocation.minExecutors": "1",
    "spark.dynamicAllocation.maxExecutors": "5",
    "spark.dynamicAllocation.shuffleTracking.enabled": "true",
    "spark.dynamicAllocation.executorIdleTimeout": "60",
    "spark.dynamicAllocation.schedulerBacklogTimeout": "60",
    "spark.dynamicAllocation.sustainedSchedulerBacklogTimeout": "420",
}
# Added only when the batch runs with more than one thread (Phase B)
THREADED_CONF = {"spark.scheduler.mode": "FAIR"}
# Applied by every nightly DI run (task edpspark-ingestion-2.0.1) but missing from the Phase A/B runs; added for
# parity from 0.2.0 on (Spark 3.5 rebase default is EXCEPTION, i.e. a date before 1582 would fail the write).
# *InWrite = LEGACY, same as the PROD batch-runner and commit-error DI tasks:
# the ADW external tables read parquet dates in the Julian calendar before 1582-10-15, so a CORRECTED write shows
# those dates moved (+2 days in years 1-99, -8 to -10 days for dates in the 14th to 16th century). LEGACY writes them
# rebased, with the writer flags in the footer; with the session time zone UTC every date from 1582-10-15 on is
# written unchanged. *InRead stay CORRECTED (Spark-written files carry their own flags).
NIGHTLY_PARITY_CONF = {
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.sql.parquet.int96RebaseModeInRead": "CORRECTED",
    "spark.sql.parquet.int96RebaseModeInWrite": "LEGACY",
    "spark.sql.parquet.datetimeRebaseModeInRead": "CORRECTED",
    "spark.sql.parquet.datetimeRebaseModeInWrite": "LEGACY",
}
# TCP keepalive for the executors' JDBC reads. Data Flow sets these flags on the driver only, so an executor socket whose
# path is dropped silently (no RST) waits for the first row until the table timeout. With keepalive it fails after about
# 10 min (300 s idle + 5 x 60 s probes) and Spark retries the task. Same value as the PROD DI tasks
#; the -XX flags are the Data Flow defaults this key replaces. Sent on every run, all versions.
EXECUTOR_KEEPALIVE_CONF = {
    "spark.executor.extraJavaOptions": (
        "-XX:+IgnoreUnrecognizedVMOptions -XX:-UseJVMCICompiler -XX:+EagerJVMCI "
        "-Doracle.net.keepAlive=true -Doracle.net.TCP_KEEPIDLE=300 "
        "-Doracle.net.TCP_KEEPINTERVAL=60 -Doracle.net.TCP_KEEPCOUNT=5"
    ),
}
