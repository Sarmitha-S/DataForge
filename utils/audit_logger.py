import logging
import json
import uuid

from datetime import datetime, timezone

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    TimestampType,
    LongType,
    DoubleType
)


class AuditLogger:

    SCHEMA = StructType([
        StructField("AuditID", StringType(), False),
        StructField("RunID", StringType(), False),
        StructField("PipelineName", StringType(), False),
        StructField("Environment", StringType(), False),
        StructField("SourceSystem", StringType(), False),
        StructField("ObjectName", StringType(), False),
        StructField("BatchID", LongType(), True),
        StructField("StartTime", TimestampType(), False),
        StructField("EndTime", TimestampType(), True),
        StructField("DurationSec", DoubleType(), True),
        StructField("RecordsRead", LongType(), True),
        StructField("RecordsWritten", LongType(), True),
        StructField("RecordsRejected", LongType(), True),
        StructField("Status", StringType(), False),
        StructField("ErrorMessage", StringType(), True),
        StructField("AdditionalMetrics", StringType(), True),
        StructField("LoggedAt", TimestampType(), False)
    ])

    def __init__(
        self,
        spark,
        audit_table,
        pipeline_name,
        environment,
        source_system,
        run_id=None,
        enabled=True,
        log_level="INFO"
    ):
        self.spark = spark
        self.audit_table = audit_table
        self.pipeline_name = pipeline_name
        self.environment = environment
        self.source_system = source_system
        self.run_id = run_id or str(uuid.uuid4())
        self.enabled = enabled

        self.logger = logging.getLogger(pipeline_name)
        self.logger.setLevel(log_level.upper())

    @staticmethod
    def current_time():
        return datetime.now(timezone.utc)

    def log(
        self,
        object_name,
        status,
        start_time,
        end_time=None,
        batch_id=None,
        records_read=None,
        records_written=None,
        records_rejected=None,
        error_message=None,
        metrics=None
    ):

        if not self.enabled:
            return

        allowed_statuses = {
            "RUNNING",
            "SUCCESS",
            "FAILED",
            "SKIPPED",
            "CANCELLED"
        }

        if status not in allowed_statuses:
            raise ValueError(
                f"Invalid audit status: {status}"
            )

        duration = (
            (end_time - start_time).total_seconds()
            if end_time is not None
            else None
        )

        audit_record = [(
            str(uuid.uuid4()),
            self.run_id,
            self.pipeline_name,
            self.environment,
            self.source_system,
            object_name,
            batch_id,
            start_time,
            end_time,
            duration,
            records_read,
            records_written,
            records_rejected,
            status,
            error_message,
            json.dumps(metrics, default=str)
            if metrics is not None else None,
            self.current_time()
        )]

        audit_df = self.spark.createDataFrame(
            audit_record,
            schema=self.SCHEMA
        )

        try:
            (
                audit_df.write
                .format("delta")
                .mode("append")
                .saveAsTable(self.audit_table)
            )

            self.logger.info(
                "Audit recorded: %s | %s | %s",
                self.run_id,
                object_name,
                status
            )

        except Exception:
            self.logger.error(
                "Audit write failed for object: %s",
                object_name
            )
            raise