from delta.tables import DeltaTable
from pyspark.sql import functions as F
from framework.data_quality import validate

RAW = "/mnt/raw-zone/"
TARGET = "/mnt/standardized-zone/"

def q(c):
    return '`' + c.replace('`', '``') + '`'


def read_source(spark, config):
    src = config['source']

    reader = spark.read.format(src['format'])

    if src['format'] == 'csv':
        reader = reader.option('header', True).option('mode', 'FAILFAST')

    if src['format'] == 'json':
        reader = reader.option('multiLine', True).option('mode', 'FAILFAST')

    reader = reader.options(**src.get('options', {}))

    if src.get('recursive', False):
        reader = reader.option('recursiveFileLookup', True)

    return add_file_cdc(reader.load(RAW + src['path']), config)


def add_file_cdc(df, config):
    column = config['source'].get('file_date_column')
    if not column:
        return df
    if column in df.columns:
        raise ValueError('Reserved file date column already exists')
    stamp = F.regexp_extract(F.col('_metadata.file_name'), r'_(\d{8})\.csv$', 1)
    iso = F.concat_ws('-', F.substring(stamp, 1, 4),
                      F.substring(stamp, 5, 2), F.substring(stamp, 7, 2))
    return df.withColumn(column, iso.try_cast('date'))


def ingest_batch(spark, config, raw):

    ing = config['ingestion']

    path = TARGET + config['target']['path']

    keys = ing['primary_keys']
    cdc = ing['cdc_column']

    mode = ing['write_mode']
    scd = ing['scd_type']

    if mode not in ('overwrite', 'merge') or scd not in (None, 1, 2):
        raise ValueError('Invalid strategy')

    exists = DeltaTable.isDeltaTable(spark, path)

    if mode == 'overwrite' and ing.get('load_type') != 'full':
        raise ValueError('Overwrite requires load_type=full in configuration')

    records_read = raw.count()

    # Data quality validation
    df = validate(raw, config)

    accepted = df.count()

    if mode == "overwrite" and accepted == 0:
        raise ValueError("Empty overwrite blocked")

    metrics = {
        "records_read": records_read,
        "records_accepted": accepted,
        "records_deduplicated": records_read - accepted,
        "records_rejected": 0
    }

    reserved = {
        'effective_from',
        'effective_to',
        'is_current',
        '__action'
    }

    if reserved & set(df.columns):
        raise ValueError('Reserved source column')

    if scd in (1, 2) and not cdc:
        raise ValueError('CDC column required')

    # Prepare SCD Type 2 columns
    if scd == 2:
        df = (
            df.withColumn(
                'effective_from',
                F.col(q(cdc))
            )
            .withColumn(
                'effective_to',
                F.lit(None).cast('timestamp')
            )
            .withColumn(
                'is_current',
                F.lit(True)
            )
        )

    # Initial load or full overwrite
    if not exists or mode == 'overwrite':

        (
            df.write
            .format('delta')
            .mode('overwrite' if exists else 'append')
            .save(path)
        )

        return dict(metrics, records_written=accepted)

    # Existing Delta target
    target = DeltaTable.forPath(spark, path)
    old = target.toDF()

    if dict(df.dtypes) != dict(old.dtypes):
        raise ValueError(
            'Target schema mismatch; explicit migration required'
        )

    match = ' AND '.join(
        f't.{q(k)} = s.{q(k)}'
        for k in keys
    )

    if scd == 2:
        match += ' AND t.is_current = true'

    current = old.filter('is_current') if scd == 2 else old

    # Validate target key uniqueness
    if (
        current.groupBy(*keys)
        .count()
        .filter('count > 1')
        .limit(1)
        .count()
    ):
        raise ValueError('Target key uniqueness violation')

    # Identify business columns
    business = [
        c for c in df.columns
        if c not in set(keys + [cdc]) | reserved
    ]

    changed = ' OR '.join(
        f'NOT (t.{q(c)} <=> s.{q(c)})'
        for c in business
    ) or 'false'

    joined = (
        df.alias('s')
        .join(
            current.alias('t'),
            F.expr(match),
            'inner'
        )
    )

    # Reject conflicting records at identical CDC timestamps
    if scd in (1, 2):

        if (
            joined.filter(
                F.expr(
                    f's.{q(cdc)} = t.{q(cdc)} '
                    f'AND ({changed})'
                )
            )
            .limit(1)
            .count()
        ):
            raise ValueError(
                'Conflicting records at identical CDC timestamp'
            )

    # Insert-only ingestion
    if scd is None:

        if (
            joined.filter(F.expr(changed))
            .limit(1)
            .count()
        ):
            raise ValueError(
                'Existing immutable key has different payload'
            )

        (
            target.alias('t')
            .merge(df.alias('s'), match)
            .whenNotMatchedInsertAll()
            .execute()
        )

    # SCD Type 1
    elif scd == 1:

        (
            target.alias('t')
            .merge(df.alias('s'), match)
            .whenMatchedUpdateAll(
                condition=f's.{q(cdc)} > t.{q(cdc)}'
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    # SCD Type 2
    else:

        # Reject late changes that would corrupt history
        late_condition = (
            f's.{q(cdc)} < t.{q(cdc)} '
            f'AND ({changed})'
        )

        if (
            joined.filter(F.expr(late_condition))
            .limit(1)
            .count()
        ):

            # Allow replay of existing historical versions
            late = (
                joined.filter(F.expr(late_condition))
                .select('s.*')
            )

            historical = ' AND '.join(
                f'h.{q(c)} <=> s.{q(c)}'
                for c in keys + [cdc] + business
            )

            if (
                late.alias('s')
                .join(
                    old.alias('h'),
                    F.expr(historical),
                    'left_anti'
                )
                .limit(1)
                .count()
            ):
                raise ValueError(
                    'Late SCD2 change requires historical repair'
                )

        # Identify newer records with business changes
        newer = (
            joined.filter(
                F.expr(
                    f's.{q(cdc)} > t.{q(cdc)} '
                    f'AND ({changed})'
                )
            )
            .select('s.*')
        )

        # Stage records for atomic expire and insert
        staged = (
            df.withColumn('__action', F.lit('match'))
            .unionByName(
                newer.withColumn(
                    '__action',
                    F.lit('insert')
                )
            )
        )

        values = {
            c: f's.{q(c)}'
            for c in df.columns
        }

        (
            target.alias('t')
            .merge(
                staged.alias('s'),
                match + " AND s.__action = 'match'"
            )
            .whenMatchedUpdate(
                condition=(
                    f's.{q(cdc)} > t.{q(cdc)} '
                    f'AND ({changed})'
                ),
                set={
                    'effective_to': f's.{q(cdc)}',
                    'is_current': 'false'
                }
            )
            .whenMatchedUpdate(
                condition=f's.{q(cdc)} > t.{q(cdc)}',
                set={
                    cdc: f's.{q(cdc)}'
                }
            )
            .whenNotMatchedInsert(values=values)
            .execute()
        )

    # Retrieve Delta operation metrics
    op = (
        target.history(1)
        .select("operationMetrics")
        .first()[0]
        or {}
    )

    metrics["records_written"] = (
        int(op.get("numTargetRowsInserted", 0))
        + int(op.get("numTargetRowsUpdated", 0))
    )

    return metrics


METRIC_FIELDS = ("records_read", "records_accepted", "records_deduplicated",
                 "records_rejected", "records_written")


def make_file_batch_writer(config, metrics_path):
    # Capture only serializable configuration and paths, not SparkSession.
    def write_batch(batch, batch_id):
        from framework.data_ingestion import ingest_batch, METRIC_FIELDS
        session = batch.sparkSession
        from pyspark.sql import functions as F
        if batch.isEmpty():
            return
        # Never silently discard rescued source values.
        for rescue_column in ('_rescued_data', ''):
            if rescue_column in batch.columns:
                quoted = '`' + rescue_column.replace('`', '``') + '`'
                if batch.filter(F.col(quoted).isNotNull()).limit(1).count():
                    raise ValueError('Auto Loader rescued unexpected source data')
                batch = batch.drop(rescue_column)
        metrics = ingest_batch(session, config, batch)
        row = (int(batch_id),) + tuple(int(metrics[k]) for k in METRIC_FIELDS)
        schema = "batch_id long, " + ", ".join(k + " long" for k in METRIC_FIELDS)
        (session.createDataFrame([row], schema)
         .write.format("delta").mode("append").save(metrics_path))
    return write_batch


def ingest(spark, config):
    src = config['source']
    if src.get('processing_mode', 'batch') != 'incremental_files':
        return ingest_batch(spark, config, read_source(spark, config))

    import uuid
    ing = config['ingestion']
    fmt = src['format']
    if (fmt not in ('parquet', 'csv') or ing['write_mode'] != 'merge'
            or ing['scd_type'] not in ((None, 1) if fmt == 'csv' else (None,))):
        raise ValueError('Unsupported incremental file strategy')
    if fmt == 'csv' and ing['scd_type'] == 1 and not src.get('file_date_column'):
        raise ValueError('CSV SCD1 requires file date metadata')
    if src.get('file_date_column'):
        path = TARGET + config['target']['path']
        if DeltaTable.isDeltaTable(spark, path):
            existing = DeltaTable.forPath(spark, path).toDF()
            cdc = ing['cdc_column']
            if cdc not in existing.columns or existing.filter(F.col(q(cdc)).isNull()).limit(1).count():
                raise ValueError('Existing target requires explicit file-date migration before ingestion')
    checkpoint = TARGET + src['checkpoint_path']
    metrics_path = TARGET + '_ingestion_metrics/' + config['table_name'] + '/' + uuid.uuid4().hex
    schema = "batch_id long, " + ", ".join(k + " long" for k in METRIC_FIELDS)
    spark.createDataFrame([], schema).write.format('delta').mode('append').save(metrics_path)

    reader = (spark.readStream.format('cloudFiles')
              .option('cloudFiles.format', fmt)
              .option('cloudFiles.schemaLocation', checkpoint + '/schema')
              .option('cloudFiles.inferColumnTypes', str(fmt == 'parquet').lower())
              .option('cloudFiles.includeExistingFiles', 'true')
              .option('cloudFiles.allowOverwrites', 'false')
              .option('cloudFiles.schemaEvolutionMode', 'failOnNewColumns')
              .option('rescuedDataColumn', '_rescued_data')
              .option('recursiveFileLookup', str(src.get('recursive', fmt == 'parquet') if fmt == 'csv' else True).lower())
              .option('pathGlobFilter', '*.' + fmt))
    if fmt == 'csv':
        reader = reader.options(**src.get('options', {}))
    stream = add_file_cdc(reader.load(RAW + src['path']), config)
    query = (stream.writeStream
             .option('checkpointLocation', checkpoint + '/stream')
             .trigger(availableNow=True)
             .foreachBatch(make_file_batch_writer(config, metrics_path))
             .start())
    query.awaitTermination()
    rows = spark.read.format('delta').load(metrics_path)
    totals = rows.agg(*[F.coalesce(F.sum(k), F.lit(0)).alias(k) for k in METRIC_FIELDS]).first()
    return {k: int(totals[k]) for k in METRIC_FIELDS}
