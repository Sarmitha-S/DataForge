from functools import reduce
from pyspark.sql import functions as F, types as T
from pyspark.sql.window import Window


def q(name):
    return '`' + name.replace('`', '``') + '`'


def any_of(items):
    return reduce(lambda a, b: a | b, items, F.lit(False))


def normalize(col, actual, expected, path, nullable):
    """Return normalized expression and invalid-value predicate."""
    if isinstance(actual, T.StructType) and not isinstance(expected, T.StructType):
        fields = {f.name: f.dataType for f in actual}
        wrappers = ('$oid', '$date', '$numberLong', '$numberInt', '$numberDouble', '$numberDecimal')
        if len(fields) == 1 and next(iter(fields)) in wrappers:
            key = next(iter(fields))
            inner = col.getField(key)
            if key == '$date' and isinstance(fields[key], T.StructType):
                if fields[key].fieldNames() != ['$numberLong']:
                    raise ValueError(f'Unsupported BSON date at {path}')
                ms = inner.getField('$numberLong').try_cast('long')
                value = F.timestamp_millis(ms)
                return value, col.isNotNull() & value.isNull()
            return normalize(inner, fields[key], expected, path, nullable)
    if isinstance(expected, T.StructType):
        if not isinstance(actual, T.StructType):
            raise ValueError(f'Expected struct at {path}, got {actual}')
        fields = {f.name: f.dataType for f in actual}
        extra = set(fields) - set(expected.fieldNames())
        if extra: raise ValueError(f'Unexpected nested fields at {path}: {extra}')
        values, checks = [], []
        for field in expected:
            p = path + '.' + field.name
            if field.name not in fields:
                if p not in nullable: raise ValueError(f'Missing nested field: {p}')
                v, bad = F.lit(None).cast(field.dataType), F.lit(False)
            else:
                v, bad = normalize(col.getField(field.name), fields[field.name], field.dataType, p, nullable)
            values.append(v.alias(field.name))
            checks.append(bad | (v.isNull() if p not in nullable else F.lit(False)))
        return F.when(col.isNotNull(), F.struct(*values)), col.isNotNull() & any_of(checks)
    if isinstance(expected, T.ArrayType):
        if not isinstance(actual, T.ArrayType): raise ValueError(f'Expected array at {path}')
        def convert(x): return normalize(x, actual.elementType, expected.elementType, path+'[]', nullable)[0]
        def invalid(x): return x.isNull() | normalize(x, actual.elementType, expected.elementType, path+'[]', nullable)[1]
        return F.transform(col, convert), F.coalesce(F.exists(col, invalid), F.lit(False))
    if isinstance(actual, (T.StructType, T.ArrayType, T.MapType)):
        raise ValueError(f'Unexpected complex type at {path}')
    value = col.try_cast(expected)
    bad = col.isNotNull() & value.isNull()
    if isinstance(expected, (T.ByteType, T.ShortType, T.IntegerType, T.LongType)):
        bad = bad | (col.isNotNull() & (col.try_cast('decimal(38,10)') != value.cast('decimal(38,10)')))
    return value, F.coalesce(bad, F.lit(False))


def validate(df, config):
    rules, ing = config['data_quality'], config['ingestion']
    df = df.drop(*rules.get('ignored_source_columns', []))
    schema = rules['schema']
    if len({c.lower() for c in df.columns}) != len(df.columns): raise ValueError('Ambiguous column names')
    extra, missing = set(df.columns)-set(schema), set(schema)-set(df.columns)
    if extra and rules.get('reject_unexpected_columns'): raise ValueError(f'Unexpected columns: {sorted(extra)}')
    if missing: raise ValueError(f'Missing columns: {sorted(missing)}')
    expected = T.StructType.fromDDL(','.join(q(c)+' '+t for c,t in schema.items()))
    mandatory = set(ing['primary_keys'] + rules['non_nullable_columns'])
    if ing['cdc_column']: mandatory.add(ing['cdc_column'])
    values, checks = [], []
    for field in expected:
        c = field.name
        v, bad = normalize(F.col(q(c)), df.schema[c].dataType, field.dataType, c, set(rules.get('nullable_nested_fields', [])))
        if c in mandatory:
            bad = bad | v.isNull()
            if isinstance(field.dataType, T.StringType): bad = bad | (F.trim(v)=='')
        values.append(v.alias(c))
        checks.append(F.when(bad, F.lit(c)))
    flagged = df.select(*values, F.concat_ws(',', *checks).alias('__dq_errors'))
    invalid = flagged.filter(F.col('__dq_errors')!='').groupBy('__dq_errors').count().limit(20).collect()
    if invalid: raise ValueError(f'DQ invalid fields/counts: {invalid}')
    clean = flagged.drop('__dq_errors')
    if ing['duplicate_policy'] in ('identical','deduplicate_identical'): clean = clean.dropDuplicates()
    if ing['duplicate_policy'] == 'latest_cdc':
        cdc = ing['cdc_column']
        if ing['scd_type'] != 1 or not cdc:
            raise ValueError('latest_cdc requires SCD1 and CDC column')
        clean = clean.dropDuplicates()
        if clean.groupBy(*(ing['primary_keys'] + [cdc])).count().filter('count > 1').limit(1).count():
            raise ValueError('Conflicting records for same key and CDC date')
        window = Window.partitionBy(*ing['primary_keys']).orderBy(F.col(q(cdc)).desc())
        clean = clean.withColumn('__dq_rank', F.row_number().over(window)).filter('__dq_rank = 1').drop('__dq_rank')
    if clean.groupBy(*ing['primary_keys']).count().filter('count > 1').limit(1).count(): raise ValueError('Duplicate or conflicting primary keys')
    if not rules['allow_empty'] and not clean.limit(1).count(): raise ValueError('Empty input; target protected')
    return clean
