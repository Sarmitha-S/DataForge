import json
import logging
from threading import Lock
from datetime import datetime, timezone
import base64

from concurrent.futures import (
    ThreadPoolExecutor,
    as_completed
)

from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

from utils.secret_manager import SecretManager
from utils.config_validator import ConfigValidator
from utils.audit_logger import AuditLogger


def make_batch_writer(root, routing_root, metrics_root, compression, capture_offsets):
    """Spark Connect callback: captures only strings and a boolean."""
    def write_batch(batch, batch_id):
        import json
        from datetime import datetime, timezone
        from pyspark.sql import functions as F

        spark = batch.sparkSession
        batch_id = int(batch_id)
        suffix = f"batch-{batch_id:020d}"
        started = datetime.now(timezone.utc)
        marker = f"{routing_root}/{suffix}"
        # Keep the original ingestion timestamp across retries, including midnight.
        spark.createDataFrame([(started.isoformat(),)], "stamp string").write.mode("ignore").parquet(marker)
        stamps = spark.read.parquet(marker).select("stamp").take(2)
        if len(stamps) != 1 or not stamps[0][0]:
            raise RuntimeError("Invalid batch routing marker")
        stamp = stamps[0][0]
        date = datetime.fromisoformat(stamp).date().isoformat()
        batch = batch.withColumn("ingestion_timestamp", F.to_timestamp(F.lit(stamp))).withColumn("ingestion_date", F.lit(date).cast("date")).persist()
        try:
            row = batch.agg(
                F.count("*").alias("records_read"),
                F.count(F.when(F.col("record_status") == "VALID", 1)).alias("records_written"),
                F.count(F.when(F.col("record_status") == "QUARANTINED", 1)).alias("records_rejected")
            ).first()
            counts = {k: int(row[k]) for k in ("records_read", "records_written", "records_rejected")}
            if counts["records_read"] != counts["records_written"] + counts["records_rejected"]:
                raise RuntimeError("Record reconciliation failed")
            offsets = []
            if capture_offsets:
                offsets = [r.asDict() for r in batch.groupBy("kafka_partition").agg(F.min("kafka_offset").alias("first_offset"), F.max("kafka_offset").alias("last_offset_inclusive")).collect()]
            for status, count, folder in (
                ("VALID", counts["records_written"], f"{root}/{date}/{suffix}"),
                ("QUARANTINED", counts["records_rejected"], f"{root}/invalid/{date}/{suffix}")
            ):
                if count:
                    batch.filter(F.col("record_status") == status).drop("record_status").write.option("compression", compression).mode("overwrite").parquet(folder)
            # Persist metrics before returning; never mutate driver variables.
            record = (batch_id, started.isoformat(), datetime.now(timezone.utc).isoformat(), counts["records_read"], counts["records_written"], counts["records_rejected"], date, json.dumps(offsets))
            spark.createDataFrame([record], "batch_id long, started string, ended string, records_read long, records_written long, records_rejected long, ingestion_date string, offsets_json string").write.mode("overwrite").parquet(f"{metrics_root}/{suffix}")
        finally:
            batch.unpersist()
    return write_batch


class KafkaIngestion:

    def __init__(
        self,
        spark,
        dbutils,
        config,
        raw_base_path,
        checkpoint_base_path,
        audit_table,
        run_id=None
    ):

        ConfigValidator.validate_kafka(config)
        if config["streaming"]["trigger"] != "available_now":
            raise ValueError("This writer supports available_now only")

        self.dbutils = dbutils
        self.audit_lock = Lock()
        self.spark = spark
        self.config = config
        self.raw_base_path = raw_base_path.rstrip("/")
        self.checkpoint_base_path = checkpoint_base_path.rstrip("/")

        if (
            self.raw_base_path == self.checkpoint_base_path
            or self.checkpoint_base_path.startswith(
                self.raw_base_path + "/"
            )
            or self.raw_base_path.startswith(
                self.checkpoint_base_path + "/"
            )
        ):
            raise ValueError(
                "Data and checkpoint roots must be separate"
            )

        monitoring = config["monitoring"]

        self.logger = logging.getLogger(
            config["pipeline_name"]
        )

        self.logger.setLevel(
            monitoring["log_level"].upper()
        )

        auth = config["authentication"]

        secret_manager = SecretManager(
            dbutils,
            auth["secret_scope"]
        )

        self.secrets = {
            name: secret_manager.get_secret(key)
            for name, key in auth["secret_keys"].items()
        }

        self.audit = AuditLogger(
            spark=spark,
            audit_table=audit_table,
            pipeline_name=config["pipeline_name"],
            environment=config["environment"],
            source_system=config["source_system"],
            run_id=run_id,
            enabled=monitoring["enabled"],
            log_level=monitoring["log_level"]
        )

    # --------------------------------------------------
    # Kafka source connection
    # --------------------------------------------------
    def sanitize_error(self, exc):
        message = f"{type(exc).__name__}: {str(exc)}"
        secrets = sorted(
            [
                str(value)
                for value in self.secrets.values()
                if value
            ],
            key=len,
            reverse=True
        )
        for secret in secrets:
            message = message.replace(
                secret,
                "[REDACTED]"
            )
        pair = f"{self.secrets['schema_registry_api_key']}:{self.secrets['schema_registry_api_secret']}"
        return message.replace(base64.b64encode(pair.encode()).decode(), "[REDACTED]")

    def read_stream(self, topic):

        connection = self.config["connection"]
        streaming = self.config["streaming"]

        api_key = self.secrets["api_key"]
        api_secret = self.secrets["api_secret"]

        jaas_config = (
            "kafkashaded.org.apache.kafka.common.security."
            "plain.PlainLoginModule required "
            f'username="{api_key}" '
            f'password="{api_secret}";'
        )

        return (
            self.spark.readStream
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                self.secrets["bootstrap_servers"]
            )
            .option("subscribe", topic["topic_name"])
            .option(
                "kafka.security.protocol",
                connection["security_protocol"]
            )
            .option(
                "kafka.sasl.mechanism",
                connection["sasl_mechanism"]
            )
            .option(
                "kafka.sasl.jaas.config",
                jaas_config
            )
            .option(
                "startingOffsets",
                streaming["starting_offsets"]
            )
            .option(
                "failOnDataLoss",
                str(streaming["fail_on_data_loss"]).lower()
            )
            .option(
                "maxOffsetsPerTrigger",
                streaming["max_offsets_per_trigger"]
            )
            .load()
        )

    # --------------------------------------------------
    # Avro deserialization using Schema Registry
    # --------------------------------------------------

    def deserialize(self, df, topic):

        error_config = self.config["error_handling"]

        mode = (
            "PERMISSIVE"
            if error_config["deserialization_failure"]
            == "quarantine"
            else "FAILFAST"
        )

        registry_key = self.secrets[
            "schema_registry_api_key"
        ]

        registry_secret = self.secrets[
            "schema_registry_api_secret"
        ]

        registry_options = {
            "confluent.schema.registry.basic.auth.credentials.source":
                "USER_INFO",
            "confluent.schema.registry.basic.auth.user.info":
                f"{registry_key}:{registry_secret}",
            "mode": mode,
            "avroSchemaEvolutionMode": "restart"
        }

        return df.withColumn(
            "payload",
            from_avro(
                data=F.col("value"),
                jsonFormatSchema=None,
                subject=topic["schema"]["subject"],
                schemaRegistryAddress=self.secrets[
                    "schema_registry_url"
                ],
                options=registry_options
            )
        )

    # --------------------------------------------------
    # Metadata enrichment and logical quarantine
    # --------------------------------------------------

    def enrich_metadata(self, df, topic):

        metadata = self.config["metadata"]
        error_config = self.config["error_handling"]

        invalid_payload = (
            F.col("value").isNull()
            | F.col("payload").isNull()
        )

        for field in topic["schema"]["required_fields"]:
            invalid_payload = invalid_payload | F.col(f"payload.{field}").isNull()

        if error_config["deserialization_failure"] == "fail":

            status_expression = F.when(
                invalid_payload,
                F.raise_error(
                    F.lit("Invalid Kafka payload")
                ).cast("string")
            ).otherwise(F.lit("VALID"))

        else:

            status_expression = F.when(
                invalid_payload,
                F.lit("QUARANTINED")
            ).otherwise(F.lit("VALID"))

        df = (
            df.withColumn(
                "record_status",
                status_expression
            )
            .withColumn(
                "error_reason",
                F.when(
                    F.col("value").isNull(),
                    F.lit("NULL_KAFKA_PAYLOAD")
                ).when(
                    invalid_payload,
                    F.lit("INVALID_AVRO_OR_REQUIRED_FIELD")
                ).otherwise(F.lit(None).cast("string"))
            )
        )

        columns = [
            "payload.*",
            "record_status",
            "error_reason"
        ]

        if metadata["include_kafka_metadata"]:

            columns.extend([
                F.col("key").cast("string").alias(
                    "kafka_key"
                ),
                F.col("topic").alias(
                    "kafka_topic"
                ),
                F.col("partition").alias(
                    "kafka_partition"
                ),
                F.col("offset").alias(
                    "kafka_offset"
                ),
                F.col("timestamp").alias(
                    "kafka_timestamp"
                )
            ])

        if metadata["preserve_raw_payload"]:

            columns.append(
                F.col("value").alias("raw_payload")
            )

        elif error_config["preserve_failed_payload"]:

            columns.append(
                F.when(
                    F.col("record_status") == "QUARANTINED",
                    F.col("value")
                ).alias("raw_payload")
            )

        result = df.select(*columns)

        return result

    def log_audit(self, **kwargs):
        with self.audit_lock:
            self.audit.log(**kwargs)

    def process_topic(self, topic):
        import uuid
        name = topic["topic_name"]
        monitoring = self.config["monitoring"]
        target = self.config["target"]
        streaming = self.config["streaming"]
        start = self.audit.current_time()
        root = f"{self.raw_base_path}/{topic['target_path']}"
        checkpoint = f"{self.checkpoint_base_path}/{topic['checkpoint_path']}"
        routing_root = checkpoint + "_routing_v3"
        metrics_root = checkpoint + "_metrics/" + uuid.uuid4().hex
        totals = {"records_read": 0, "records_written": 0, "records_rejected": 0}
        batches = 0
        query = None
        write_batch = make_batch_writer(root, routing_root, metrics_root, target["compression"], monitoring["capture_offset_range"])
        try:
            self.log_audit(object_name=name, status="RUNNING", start_time=start)
            self.dbutils.fs.mkdirs(metrics_root)
            df = self.enrich_metadata(self.deserialize(self.read_stream(topic), topic), topic)
            writer = df.writeStream.outputMode("append").option("checkpointLocation", checkpoint).queryName(name).foreachBatch(write_batch)
            if streaming["trigger"] == "available_now":
                writer = writer.trigger(availableNow=True)
            else:
                writer = writer.trigger(processingTime=streaming["processing_time_interval"])
            query = writer.start()
            query.awaitTermination()
            # Only read completed callback metrics after the query terminates.
            paths = [entry.path for entry in self.dbutils.fs.ls(metrics_root) if entry.name.startswith("batch-") and entry.isDir()]
            if paths:
                rows = self.spark.read.parquet(*paths).orderBy("batch_id").collect()
                for row in rows:
                    counts = {key: int(row[key]) for key in totals}
                    for key in totals:
                        totals[key] += counts[key]
                    batches += 1
                    if monitoring["capture_batch_metrics"]:
                        self.log_audit(object_name=name, status="SUCCESS", start_time=datetime.fromisoformat(row["started"]), end_time=datetime.fromisoformat(row["ended"]), batch_id=int(row["batch_id"]), metrics={"date": row["ingestion_date"], "offsets": json.loads(row["offsets_json"]), "write_mode": "BATCH_OVERWRITE"}, **counts)
            result = {"topic": name, "status": "SUCCESS", "batch_count": batches, **totals}
            self.log_audit(object_name=name, status="SUCCESS", start_time=start, end_time=self.audit.current_time(), metrics={"batch_count": batches, "counts_scope": "CURRENT_EXECUTION"}, **totals)
            return result
        except Exception as exc:
            if query is not None and query.isActive:
                try:
                    query.stop()
                except Exception:
                    self.logger.error("Unable to stop stream: %s", name)
            try:
                self.log_audit(object_name=name, status="FAILED", start_time=start, end_time=self.audit.current_time(), error_message=self.sanitize_error(exc))
            except Exception:
                self.logger.error("Unable to persist failure audit: %s", name)
            raise

    def run(self):

        if not self.config["enabled"]:

            self.logger.info(
                "Kafka ingestion pipeline is disabled"
            )

            return {}

        topics = [
            topic
            for topic in self.config["topics"]
            if topic["enabled"]
        ]

        if not topics:

            self.logger.info(
                "No enabled Kafka topics found"
            )

            return {}

        max_workers = min(
            self.config["execution"][
                "max_concurrent_streams"
            ],
            len(topics)
        )

        if (
            self.config["streaming"]["trigger"]
            == "processing_time"
            and len(topics) > max_workers
        ):
            raise ValueError(
                "Continuous streams require a worker "
                "for every enabled topic"
            )

        results = {}
        failures = []

        self.logger.info(
            "Starting Kafka ingestion with %s workers",
            max_workers
        )

        with ThreadPoolExecutor(
            max_workers=max_workers
        ) as executor:

            futures = {
                executor.submit(
                    self.process_topic,
                    topic
                ): topic["topic_name"]
                for topic in topics
            }

            for future in as_completed(futures):

                topic_name = futures[future]

                try:

                    results[topic_name] = (
                        future.result()
                    )

                except Exception as exc:

                    failures.append(topic_name)

                    self.logger.error(
                        "Topic failed: %s | %s",
                        topic_name,
                        self.sanitize_error(exc)
                    )

        if failures:

            raise RuntimeError(
                f"Kafka ingestion failed: {failures}"
            )

        return results
