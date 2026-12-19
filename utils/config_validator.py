import re

class ConfigValidator:
    @staticmethod
    def validate_kafka(config):
        required = "config_version pipeline_name environment source_system enabled authentication connection streaming execution target metadata error_handling monitoring topics".split()
        for key in required:
            if key not in config:
                raise ValueError(f"Missing configuration: {key}")
        s = config["streaming"]
        if s["trigger"] not in ("available_now", "processing_time"):
            raise ValueError("Unsupported trigger")
        if s["trigger"] == "processing_time" and not s.get("processing_time_interval"):
            raise ValueError("Missing processing interval")
        if s["starting_offsets"] not in ("earliest", "latest") or s["max_offsets_per_trigger"] < 1:
            raise ValueError("Invalid offsets configuration")
        if config["execution"]["max_concurrent_streams"] < 1:
            raise ValueError("Invalid concurrency")
        if config["target"]["format"] != "parquet" or config["target"]["output_mode"] != "append":
            raise ValueError("Only Parquet append ingestion is supported")
        for key in ("include_kafka_metadata", "include_ingestion_timestamp"):
            if config["metadata"][key] is not True:
                raise ValueError(f"Required metadata: {key}")
        e = config["error_handling"]
        if e["deserialization_failure"] not in ("quarantine", "fail") or not e["preserve_failed_payload"] or not e["fail_on_connection_error"]:
            raise ValueError("Unsupported error handling")
        if not config["monitoring"]["capture_record_count"] or not config["monitoring"]["capture_processing_duration"]:
            raise ValueError("Counts and duration are required in this version")
        topics = config["topics"]
        if not isinstance(topics, list) or not topics:
            raise ValueError("At least one topic is required")
        for field in ("topic_name", "target_path", "checkpoint_path"):
            values = [t[field] for t in topics]
            if len(values) != len(set(values)):
                raise ValueError(f"Duplicate {field}")
        for t in topics:
            for field in ("target_path", "checkpoint_path"):
                if not re.fullmatch(r"[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*", t[field]):
                    raise ValueError(f"Invalid path: {field}")
            schema = t["schema"]
            if schema["format"] != "avro" or not schema["subject"] or not schema["required_fields"]:
                raise ValueError("Invalid Avro configuration")
        return True
