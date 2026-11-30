"""Transformações distribuídas com contratos explícitos de esquema e ordenação."""
from collections.abc import Sequence

from pyspark.sql import DataFrame, Window, functions as F


def _require(df: DataFrame, columns: Sequence[str]) -> None:
    if not columns or len(set(columns)) != len(columns):
        raise ValueError('Informe colunas distintas e não vazias.')
    if len(set(df.columns)) != len(df.columns):
        raise ValueError('O DataFrame contém nomes de colunas duplicados.')
    missing = set(columns) - set(df.columns)
    if missing:
        raise ValueError(f'Colunas ausentes: {sorted(missing)}')


def _col(name: str):
    return F.col('`' + name.replace('`', '``') + '`')


def _validate_order(df: DataFrame, keys: Sequence[str], order: Sequence[str]) -> None:
    columns = [*keys, *order]
    _require(df, columns)
    invalid = _col(columns[0]).isNull()
    for name in columns[1:]:
        invalid = invalid | _col(name).isNull()
    if df.where(invalid).limit(1).count():
        raise ValueError('Chaves e colunas de ordenação não podem ser nulas.')
    if '__n' in columns:
        raise ValueError('Nome reservado: __n')
    if df.groupBy(*map(_col, columns)).agg(F.count('*').alias('__n')).where(F.col('__n') > 1).limit(1).count():
        raise ValueError('Cursor duplicado para a mesma chave de negócio.')


def latest(df: DataFrame, keys: Sequence[str], order: Sequence[str], *, validate: bool = True) -> DataFrame:
    """Seleciona uma linha por chave, com ordenação decrescente lexicográfica."""
    if not keys or not order:
        raise ValueError('Informe chaves e cursor.')
    _require(df, [*keys, *order])
    if validate:
        _validate_order(df, keys, order)
    marker = '__row_number'
    if marker in df.columns:
        raise ValueError(f'Nome reservado: {marker}')
    window = Window.partitionBy(*map(_col, keys)).orderBy(*[_col(c).desc() for c in order])
    return df.withColumn(marker, F.row_number().over(window)).where(F.col(marker) == 1).drop(marker)


def latest_aggregate(df: DataFrame, keys: Sequence[str], order: Sequence[str], *, validate: bool = True) -> DataFrame:
    """Alternativa agregada para o mesmo contrato de ordenação total."""
    if not keys or not order:
        raise ValueError('Informe chaves e cursor.')
    _require(df, [*keys, *order])
    if validate:
        _validate_order(df, keys, order)
    marker = '__selected_row'
    if marker in df.columns:
        raise ValueError(f'Nome reservado: {marker}')
    payload = F.struct(*[_col(c).alias(c) for c in df.columns])
    ordering = F.struct(*[_col(c).alias(c) for c in order])
    return df.groupBy(*map(_col, keys)).agg(F.max_by(payload, ordering).alias(marker)).select(f'{marker}.*')


def union_additive(left: DataFrame, right: DataFrame) -> DataFrame:
    """Aceita novas colunas de primeiro nível; rejeita mudanças de tipo implícitas."""
    _require(left, left.columns)
    _require(right, right.columns)
    types = {field.name: field.dataType for field in left.schema}
    for field in right.schema:
        if field.name in types and types[field.name] != field.dataType:
            raise ValueError(f'Tipo incompatível: {field.name}')
    return left.unionByName(right, allowMissingColumns=True)


def merge_events(previous: DataFrame, incoming: DataFrame, keys: Sequence[str], cursor: Sequence[str]) -> DataFrame:
    """Integra eventos imutáveis; aceita reenvios idênticos e rejeita conflitos."""
    if not keys or not cursor:
        raise ValueError('Informe chaves e cursor.')
    identity = [*keys, *cursor]
    _require(previous, identity)
    _require(incoming, identity)
    if previous.schema != incoming.schema:
        raise ValueError('Normalize o esquema do log antes da integração.')
    merged = previous.unionByName(incoming).distinct()
    _validate_order(merged, keys, cursor)
    return merged


def scd1(events: DataFrame, keys: Sequence[str], effective_at: str, event_id: str) -> DataFrame:
    return latest(events, keys, [effective_at, event_id])


def scd2(events: DataFrame, keys: Sequence[str], effective_at: str, event_id: str, attributes: Sequence[str]) -> DataFrame:
    """Reconstrói intervalos [valid_from, valid_to) a partir do log completo."""
    if not keys or not attributes:
        raise ValueError('Informe chaves e atributos.')
    _require(events, [*keys, effective_at, event_id, *attributes])
    reserved = {'valid_from', 'valid_to', 'is_current', '__previous', '__position'}
    if reserved & set(events.columns):
        raise ValueError('O esquema contém nomes reservados para SCD2.')
    if events.schema[effective_at].dataType.typeName() not in ('timestamp', 'timestamp_ntz', 'date'):
        raise ValueError('A vigência deve usar data ou timestamp.')
    _validate_order(events, keys, [effective_at, event_id])
    one_per_time = latest(events, [*keys, effective_at], [event_id], validate=False)
    window = Window.partitionBy(*map(_col, keys)).orderBy(_col(effective_at))
    state = F.struct(*[_col(c).alias(c) for c in attributes])
    changed = (one_per_time.withColumn('__previous', F.lag(state).over(window))
               .withColumn('__position', F.row_number().over(window))
               .where((F.col('__position') == 1) | ~state.eqNullSafe(F.col('__previous')))
               .select(*map(_col, [*keys, effective_at, *attributes])))
    return (changed.withColumn('valid_to', F.lead(_col(effective_at)).over(window))
            .withColumnRenamed(effective_at, 'valid_from')
            .withColumn('is_current', F.col('valid_to').isNull()))
