import os
import csv, json, re, sys, traceback
from datetime import datetime, date, timedelta

import boto3
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType, StructField, StructType

# ═════════════════════════ НАСТРОЙКИ ═════════════════════════
DRY_RUN = False                                   # True = проверить всё, но в таблицу ничего не писать
TARGET_TABLE = 'iceberg.vernyi_silver.sales'
BUCKET, PREFIX = 'raw', 'vernyi_'
HEADER_SCAN_ROWS = 6
MIN_HEADER_SCORE = 9                             # из 14 колонок
MAX_REJECT_ROWS = 100                            # битые строки -> _rejects/; больше лимита = файл FAILED; 0 = строгий режим
EXCLUDE_FILES = set()
ALLOW_PERIOD_MISMATCH = set()                    # файлы, где недели не совпали с месяцем в имени, но грузим
# ═════════════════════════════════════════════════════════════

spark = SparkSession.builder.appName('Iceberg Vernyi ETL v3').getOrCreate()
spark.conf.set('spark.sql.csv.parser.columnPruning.enabled', 'false')
print(f'✓ Версия Spark: {spark.version} | DRY_RUN={DRY_RUN} | таблица: {TARGET_TABLE}')

s3 = boto3.client('s3', endpoint_url='http://minio:9000',
                  aws_access_key_id=os.environ["MINIO_ROOT_USER"], aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"])

SILVER_COLUMNS = [
    'year', 'month', 'retail_chain',
    'week_num', 'store_code', 'address', 'region_name', 'city_name',
    'product_category_3', 'product_category_4',
    'product_id', 'product_name',
    'vendor', 'manufacturer',
    'sales_quantity', 'sales_amount_rub', 'sales_cost_price',
    'average_cost_price', 'average_sell_price',
    'file_name', 'created_at', 'updated_at', 'period'
]
SILVER_TYPES = {
    'year': 'int', 'month': 'string', 'retail_chain': 'string',
    'week_num': 'int', 'store_code': 'string', 'address': 'string',
    'region_name': 'string', 'city_name': 'string',
    'product_category_3': 'string', 'product_category_4': 'string',
    'product_id': 'string', 'product_name': 'string',
    'vendor': 'string', 'manufacturer': 'string',
    'sales_quantity': 'double', 'sales_amount_rub': 'double', 'sales_cost_price': 'double',
    'average_cost_price': 'double', 'average_sell_price': 'double',
    'file_name': 'string', 'created_at': 'date', 'updated_at': 'date', 'period': 'date'
}
SQL_TYPE_MAP = {
    'int': 'INT',
    'string': 'STRING',
    'double': 'DOUBLE',
    'date': 'DATE',
}
NUMERIC_COLS = ['week_num', 'sales_quantity', 'sales_amount_rub',
                'average_sell_price', 'average_cost_price']
# average_sell_price можно пересчитать из суммы и количества, поэтому ошибки Excel (#...) там -> NULL с заметкой;
# в остальных числовых колонках любой нечисловой мусор = битая строка (average_cost_price идёт в себестоимость)
TOLERANT_ERR_COLS = {'average_sell_price'}
ID_COLS = ['store_code', 'product_id']
REQUIRED = {'week_num', 'sales_quantity', 'sales_amount_rub', 'average_cost_price'}

# Русские названия (исходный формат выгрузки) + английские (формат, в котором реально приходит
# vernyi_<month>_<year>.csv — колонки там уже называются как в Silver: week_num, store_code, ...)
SILVER_MAPPING = {
    'Неделя': 'week_num', '№ магазина': 'store_code', 'Адрес': 'address',
    'Регион': 'region_name', 'Группа': 'product_category_3',
    'Подгруппа': 'product_category_4', 'Код товара': 'product_id',
    'Наименование товара': 'product_name', 'Поставщик': 'vendor',
    'Производитель': 'manufacturer', 'Реализация шт.(кг)': 'sales_quantity',
    'Реализация Сумма': 'sales_amount_rub', 'Цена ед.': 'average_sell_price',
    'Цена вх.': 'average_cost_price',
    # английский формат — колонки уже совпадают с целевыми именами
    'week_num': 'week_num', 'store_code': 'store_code', 'address': 'address',
    'region_name': 'region_name', 'product_category_3': 'product_category_3',
    'product_category_4': 'product_category_4', 'product_id': 'product_id',
    'product_name': 'product_name', 'vendor': 'vendor', 'manufacturer': 'manufacturer',
    'sales_quantity': 'sales_quantity', 'sales_amount_rub': 'sales_amount_rub',
    'average_sell_price': 'average_sell_price', 'average_cost_price': 'average_cost_price',
}

# город из адреса: "г. Екатеринбург ул. ..." -> Екатеринбург; "г.Люберцы," -> Люберцы
CITY_RE = r'(?:^|[\s,])г\.?\s*([А-ЯЁ][А-Яа-яЁё\-]*(?:\s[А-ЯЁ][А-Яа-яЁё\-]*)?)'

_LAT2CYR = str.maketrans('aceopxykmhtb', 'асеорхукмнтв')   # латинские двойники -> кириллица

def normalize_col(name):
    if name is None:
        return ''
    s = (str(name).replace('\ufeff', '').replace(' ', '').replace('\u00A0', '')
         .replace('(', '').replace(')', '').lower())
    return s.translate(_LAT2CYR)

SILVER_MAPPING_NORM = {normalize_col(k): v for k, v in SILVER_MAPPING.items()}

MONTHS = [('january', 'Январь'), ('february', 'Февраль'), ('march', 'Март'), ('april', 'Апрель'),
          ('may', 'Май'), ('june', 'Июнь'), ('july', 'Июль'), ('august', 'Август'),
          ('september', 'Сентябрь'), ('october', 'Октябрь'), ('november', 'Ноябрь'),
          ('december', 'Декабрь')]
MONTH_EN2NUM = {en: i + 1 for i, (en, _) in enumerate(MONTHS)}
MONTH_NUM2RU = {i + 1: ru for i, (_, ru) in enumerate(MONTHS)}

# полный формат (с категорией и номером части): vernyi_candies_june_2026_part1.csv
FILE_RE_FULL = re.compile(r'^vernyi_(?P<cat>.+?)_(?P<month>[a-z]+)_(?P<year>\d{4})_part_?(?P<part>\d+)\.csv$')
# простой формат (без категории и без номера части): vernyi_april_2026.csv
FILE_RE_SIMPLE = re.compile(r'^vernyi_(?P<month>[a-z]+)_(?P<year>\d{4})\.csv$')
BREAKS = r'\r\n|\n|\r'


# ───────────── BOOTSTRAP: создаём namespace и таблицу, если их ещё нет ─────────────
def ensure_namespace_and_table():
    print("Проверяем/создаём namespace и таблицу для Верного...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.vernyi_silver")

    cols_ddl = ",\n            ".join(
        f"{col} {SQL_TYPE_MAP[SILVER_TYPES[col]]}" for col in SILVER_COLUMNS
    )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            {cols_ddl}
        )
        USING iceberg
        PARTITIONED BY (retail_chain, year, month)
        LOCATION 's3://warehouse/vernyi_silver/sales'
    """)
    print("✓ Namespace и таблица Верный готовы")


try:
    ensure_namespace_and_table()
except Exception:
    print("❌ Ошибка bootstrap для vernyi_silver")
    traceback.print_exc()
    spark.stop()
    sys.exit(1)


# ───────────── вспомогательные функции ─────────────
def weeks_of_month(y, m):
    """ISO-недели, которые пересекаются с месяцем (для июля 2026: 27-31)."""
    d, out = date(y, m, 1), set()
    while d.month == m:
        out.add(d.isocalendar()[1])
        d += timedelta(days=1)
    return out


def table_exists():
    try:
        spark.sql(f'DESCRIBE TABLE {TARGET_TABLE}')
        return True
    except Exception:
        return False


def check_table_schema():
    """Таблица уже создана bootstrap'ом выше — проверяем, что её схема совпадает с новой
    (на случай, если таблица осталась от старой версии джобы)."""
    if not table_exists():
        return
    cur = {f.name: f.dataType.simpleString() for f in spark.table(TARGET_TABLE).schema.fields}
    exp = {c: SILVER_TYPES[c] for c in SILVER_COLUMNS}
    if cur != exp:
        missing = sorted(set(exp) - set(cur))
        extra = sorted(set(cur) - set(exp))
        types = {c: (cur[c], exp[c]) for c in exp if c in cur and cur[c] != exp[c]}
        print(f'❌ Схема {TARGET_TABLE} не совпадает с новой.\n'
              f'   нет в таблице: {missing}\n   лишние в таблице: {extra}\n'
              f'   другие типы (в таблице, нужно): {types}\n'
              f'   Iceberg не расширяет int до double. Если данных в таблице нет или они от старой '
              f'джобы (дробное количество превращалось в NULL), выполните DROP TABLE {TARGET_TABLE} '
              f'и запустите заново.')
        spark.stop()
        sys.exit(1)


def fp(n, q, a, c):
    return (int(n), round(q or 0, 1), round(a or 0, 1), round(c or 0, 1))


def load_fingerprints():
    fps = {}
    if table_exists():
        q = (f"SELECT file_name, COUNT(*) n, SUM(sales_quantity) q, SUM(sales_amount_rub) a, "
             f"SUM(sales_cost_price) c FROM {TARGET_TABLE} GROUP BY file_name")
        for r in spark.sql(q).collect():
            fps[fp(r['n'], r['q'], r['a'], r['c'])] = r['file_name']
    return fps


def read_head(key, nbytes=65536):
    body = s3.get_object(Bucket=BUCKET, Key=key, Range=f'bytes=0-{nbytes - 1}')['Body'].read()
    lines = body.decode('utf-8-sig', errors='replace').splitlines()
    if len(body) >= nbytes:
        lines = lines[:-1]
    return list(csv.reader(lines[:HEADER_SCAN_ROWS], delimiter=';', quotechar='"'))


def detect_header(rows):
    scores = [sum(normalize_col(c) in SILVER_MAPPING_NORM for c in r) for r in rows]
    best = max(range(len(rows)), key=lambda i: scores[i])
    return best, scores[best]


def plan_columns(header):
    plan, unmapped, seen = [], [], {}
    for i, name in enumerate(header):
        tgt = SILVER_MAPPING_NORM.get(normalize_col(name))
        if tgt is None:
            unmapped.append((i, name))
        elif tgt in seen:
            raise ValueError(f'колонки {seen[tgt]} и {i} обе ведут в {tgt}')
        else:
            seen[tgt] = i
            plan.append((i, tgt))
    return plan, unmapped


def read_raw(path, schema, multiline):
    r = (spark.read.schema(schema)
         .option('sep', ';').option('quote', '"').option('escape', '"')
         .option('multiLine', 'true' if multiline else 'false')
         .option('mode', 'PERMISSIVE').option('columnNameOfCorruptRecord', '_corrupt')
         .csv(path))
    return r.withColumn('c0', F.regexp_replace('c0', '^\ufeff', '')).cache()


check_table_schema()
FINGERPRINTS = load_fingerprints()


# ───────────── обработка одного файла ─────────────
def process(key):
    a = {'file': key, 'status': 'OK', 'notes': [], 'lines': None, 'rows_out': None,
         'rejected': 0, 'sum_qty': None, 'sum_amount': None, 'sum_cost': None}

    if key in EXCLUDE_FILES:
        a['status'] = 'EXCLUDED'
        a['notes'].append('в EXCLUDE_FILES')
        return a

    m = FILE_RE_FULL.match(key) or FILE_RE_SIMPLE.match(key)
    if not m:
        raise ValueError('имя файла не подходит ни под vernyi_<cat>_<month>_<year>_part<N>.csv, '
                          'ни под vernyi_<month>_<year>.csv')
    month_num, year = MONTH_EN2NUM[m['month'].lower()], int(m['year'])
    path, file_name = f's3a://{BUCKET}/{key}', key[:-4]

    if table_exists():
        n_old = spark.sql(f"SELECT COUNT(*) FROM {TARGET_TABLE} WHERE file_name = '{file_name}'").first()[0]
        if n_old:
            a['status'], a['rows_out'] = 'SKIPPED', n_old
            a['notes'].append('уже есть в таблице')
            return a

    # 1. заголовок
    head = read_head(key)
    h_idx, score = detect_header(head)
    if score < MIN_HEADER_SCORE:
        raise ValueError(f'не нашёл строку заголовка в первых {HEADER_SCAN_ROWS} строках '
                         f'(лучший результат: {score} известных колонок)')
    header = head[h_idx]
    plan, unmapped = plan_columns(header)
    if unmapped:
        raise ValueError(f'незамапленные колонки (формат файла изменился? данные потерялись бы): {unmapped}')
    miss = REQUIRED - {t for _, t in plan}
    if miss:
        raise ValueError(f'в файле нет обязательных колонок: {sorted(miss)}')
    n = len(header)
    a['header_row'], a['ncols'] = h_idx + 1, n
    if h_idx > 0:
        print(f'  заголовок в строке {h_idx + 1}')

    # 2. чтение
    schema = StructType([StructField(f'c{i}', StringType(), True) for i in range(n)]
                        + [StructField('_corrupt', StringType(), True)])
    raw = read_raw(path, schema, False)
    df = None
    problems = []
    try:
        lines = spark.read.text(path).filter(F.length('value') > 0).count()
        raw_cnt = raw.count()
        corrupt = raw.filter(F.col('_corrupt').isNotNull()).count()

        multiline = False
        if corrupt:
            # часть «битых» строк могла быть записью с переносом строки в кавычках: проверяем чтением с multiLine
            corrupt0 = corrupt
            raw.unpersist()
            raw = read_raw(path, schema, True)
            multiline = True
            raw_cnt = raw.count()
            corrupt = raw.filter(F.col('_corrupt').isNotNull()).count()
            a['notes'].append(f'INFO: перечитан с multiLine, битых строк: {corrupt0} -> {corrupt}')

        embedded = 0
        if multiline:
            exprs = [F.sum(F.when(F.col(f'c{i}').isNull(), 0)
                           .otherwise(F.size(F.split(F.col(f'c{i}'), BREAKS, -1)) - 1)).alias(f'c{i}')
                     for i in range(n)]
            res = raw.filter(F.col('_corrupt').isNull()).agg(*exprs).first().asDict()
            by_col = {header[int(k[1:])]: v for k, v in res.items() if v}
            embedded = sum(by_col.values())
            if embedded:
                a['notes'].append(f'переносов строк внутри полей: {embedded}, по колонкам {by_col} '
                                  f'(заменены пробелом)')

        if lines != raw_cnt + embedded:
            problems.append(f'физических строк {lines}, а записей {raw_cnt} + переносов внутри полей {embedded}')

        # 3. удаляем строки заголовка по содержимому
        def same_as(r):
            r = (r + [''] * n)[:n]
            e = F.lit(True)
            for i, v in enumerate(r):
                e = e & F.col(f'c{i}').eqNullSafe(F.lit(v) if v != '' else F.lit(None).cast('string'))
            return e

        is_hdr = same_as(head[0])
        for r in head[1:h_idx + 1]:
            is_hdr = is_hdr | same_as(r)
        body = raw.filter(~is_hdr)
        body_cnt = body.count()
        removed = raw_cnt - body_cnt

        if removed < h_idx + 1:
            problems.append(f'строки заголовка не найдены в данных (удалено {removed}, ждали {h_idx + 1})')
        if removed > h_idx + 1:
            a['notes'].append(f'удалено {removed} строк заголовка (повторяющийся заголовок?)')
        if body_cnt == 0:
            problems.append('0 строк данных')
        a['lines'] = lines - embedded - removed       # записей данных в файле

        if embedded:
            body = body.select(*[F.regexp_replace(F.col(f'c{i}'), BREAKS, ' ').alias(f'c{i}')
                                 for i in range(n)], F.col('_corrupt'))

        # 4. переименование + trim, пустые строки -> NULL; рядом храним исходный текст строки
        df = body.select(
            *[F.when(F.trim(F.col(f'c{i}')) == '', None)
              .otherwise(F.trim(F.col(f'c{i}'))).alias(t) for i, t in plan],
            F.col('_corrupt'),
            F.concat_ws(';', *[F.coalesce(F.col(f'c{i}'), F.lit('')) for i in range(n)]).alias('_rawrow'))

        # 4b. предупреждение: коды в научной нотации (Excel мог испортить)
        id_present = [c for c in ID_COLS if c in df.columns]
        sci = df.agg(*[F.sum(F.when(F.col(c).rlike(r'^\d+([.,]\d+)?[eE][+-]?\d+$'), 1).otherwise(0)).alias(c)
                       for c in id_present]).first().asDict()
        sci = {k: v for k, v in sci.items() if v}
        if sci:
            a['notes'].append(f'WARN: значения в научной нотации (Excel мог испортить коды): {sci}')

        # 5. служебные поля
        today = datetime.now().strftime('%Y-%m-%d')
        df = (df.withColumn('file_name', F.lit(file_name))
                .withColumn('created_at', F.lit(today))
                .withColumn('updated_at', F.lit(today))
                .withColumn('month', F.lit(MONTH_NUM2RU[month_num]))
                .withColumn('year', F.lit(year))
                .withColumn('retail_chain', F.lit('Верный'))
                .withColumn('period', F.to_date(F.lit(f'{year}-{month_num:02d}-01'))))

        # 5b. город из адреса (эвристика); пустое совпадение -> NULL
        city = F.regexp_extract(F.col('address'), CITY_RE, 1)
        df = df.withColumn('city_name', F.when(city == '', None).otherwise(city))

        # 6. числа; строка считается битой, если неверное число полей или число не приводится к double
        num_present = [c for c in NUMERIC_COLS if c in df.columns]
        row_bad = F.lit(False)
        for c in num_present:
            df = df.withColumn(f'{c}__raw', F.col(c))
            t = F.regexp_replace(F.col(f'{c}__raw'), '[\\s\\u00A0\\u202F\\u2009\\u2007"\']', '')
            t = F.regexp_replace(t, '\\u2212', '-')
            t = F.regexp_replace(t, ',', '.')
            t = F.regexp_replace(t, '^(\\d+(?:\\.\\d+)?)-$', '-$1')
            t = F.when(t == '', None).otherwise(t)
            df = df.withColumn(f'{c}__t', t).withColumn(c, F.col(f'{c}__t').cast('double'))
            bad_c = F.col(f'{c}__t').isNotNull() & F.col(c).isNull()
            if c in TOLERANT_ERR_COLS:
                is_err = F.coalesce(F.col(f'{c}__raw').rlike(r'^\s*#'), F.lit(False))
                df = df.withColumn(f'_err_{c}', F.when(bad_c & is_err, 1).otherwise(0))
                bad_c = bad_c & ~is_err
            row_bad = row_bad | F.coalesce(bad_c, F.lit(False))
        df = df.withColumn('_is_bad', F.col('_corrupt').isNotNull() | row_bad)
        df = df.drop(*[f'{c}__t' for c in num_present], *[f'{c}__raw' for c in num_present])
        df = df.cache()          # дальше df используется много раз (счётчики, недели, суммы, запись)

        err_cols = [c for c in TOLERANT_ERR_COLS if f'_err_{c}' in df.columns]
        if err_cols:
            st = df.agg(*[F.sum(f'_err_{c}').alias(c) for c in err_cols]).first().asDict()
            for c in err_cols:
                if st[c]:
                    a['notes'].append(f'{c}: {st[c]} значений-ошибок Excel -> NULL '
                                      f'(пересчитаются из суммы и количества, если количество != 0)')
        df = df.drop(*[f'_err_{c}' for c in err_cols])

        # 6b. карантин: битые строки уходят в _rejects/, остальные идут дальше
        bad_df = df.filter(F.col('_is_bad'))
        rej_n = bad_df.count()
        a['rejected'] = rej_n
        if rej_n:
            rej_rows = bad_df.select('_corrupt', '_rawrow').limit(MAX_REJECT_ROWS + 1).collect()
            samples = [((r['_corrupt'] or r['_rawrow']) or '')[:300] for r in rej_rows[:3]]
            if rej_n > MAX_REJECT_ROWS:
                problems.append(f'{rej_n} битых строк (лимит MAX_REJECT_ROWS={MAX_REJECT_ROWS}); '
                                f'примеры: {[repr(x) for x in samples]}')
            else:
                rej_key = f'_rejects/{file_name}.json'
                s3.put_object(Bucket=BUCKET, Key=rej_key, Body=json.dumps(
                    [{'raw': r['_corrupt'] or r['_rawrow'], 'wrong_field_count': r['_corrupt'] is not None}
                     for r in rej_rows], ensure_ascii=False, indent=1).encode('utf-8'))
                a['notes'].append(f'REJECTS: {rej_n} битых строк отложены в s3://{BUCKET}/{rej_key} '
                                  f'и НЕ попадут в Silver; примеры: {[repr(x) for x in samples]}')
        good = df.filter(~F.col('_is_bad')).drop('_is_bad', '_corrupt', '_rawrow')

        # 6c. недели в данных должны попадать в месяц из имени файла (по хорошим строкам)
        wk = [r[0] for r in good.select('week_num').distinct().limit(200).collect()]
        weeks = {int(w) for w in wk if w is not None and float(w).is_integer()}
        frac = [w for w in wk if w is not None and not float(w).is_integer()]
        if frac:
            problems.append(f'Неделя: нецелые значения, примеры: {frac[:5]}')
        expected = weeks_of_month(year, month_num)
        a['notes'].append(f'INFO: недели в данных {sorted(weeks)}; ожидаются {sorted(expected)}')
        if not weeks <= expected and key not in ALLOW_PERIOD_MISMATCH:
            a['status'] = 'SKIPPED_PERIOD'
            a['notes'].append(f'недели {sorted(weeks - expected)} вне месяца {month_num:02d}.{year} '
                              f'из имени файла: НЕ загружен; разрешить: ALLOW_PERIOD_MISMATCH')
            return a

        # 7. город: сколько адресов не распознано
        cs = good.agg(F.sum(F.when(F.col('city_name').isNull(), 1).otherwise(0)).alias('nulls'),
                      F.countDistinct('city_name').alias('uniq')).first()
        a['notes'].append(f"INFO: город из адреса не распознан в {cs['nulls']} строках, "
                          f"найдено разных городов: {cs['uniq']}")

        # 8. недостающие колонки + типы
        for col in SILVER_COLUMNS:
            if col not in good.columns:
                good = good.withColumn(col, F.lit(None))
        final = good.select(*[F.col(c).cast(SILVER_TYPES[c]).alias(c) for c in SILVER_COLUMNS])

        # 9. средняя цена продажи: из файла, а если пусто, то сумма/количество;
        #    себестоимость = цена вх. × количество (в исходнике суммарной себестоимости нет)
        qty = F.col('sales_quantity')
        final = (final
                 .withColumn('average_sell_price', F.coalesce(
                     F.col('average_sell_price'),
                     F.when(qty.isNotNull() & (qty != 0), F.col('sales_amount_rub') / qty)))
                 .withColumn('sales_cost_price',
                             F.when(qty.isNotNull() & F.col('average_cost_price').isNotNull(),
                                    F.col('average_cost_price') * qty)))

        s = final.agg(F.count(F.lit(1)).alias('n'), F.sum('sales_quantity').alias('q'),
                      F.sum('sales_amount_rub').alias('a'), F.sum('sales_cost_price').alias('c')).first()
        rows_out = s['n']
        a.update(rows_out=rows_out, sum_qty=s['q'], sum_amount=s['a'], sum_cost=s['c'])
        if rows_out + rej_n != body_cnt:
            problems.append(f'не сходится: записей в файле {body_cnt}, к записи {rows_out}, отложено {rej_n}')

        # 10. дубликаты по содержимому
        if not problems:
            key_fp = fp(rows_out, s['q'], s['a'], s['c'])
            twin = FINGERPRINTS.get(key_fp)
            if twin and twin != file_name:
                a['status'] = 'DUPLICATE'
                a['notes'].append(f'содержимое идентично {twin} ({rows_out} строк, те же суммы): НЕ загружен')
                return a
            FINGERPRINTS[key_fp] = file_name

        # 11. запись + сверка (таблица уже создана bootstrap'ом в начале джобы)
        suffix = '_WITH_REJECTS' if rej_n else ''
        if problems:
            a['status'] = 'FAILED'
            a['notes'] += problems
        elif DRY_RUN:
            a['status'] = 'DRY_OK' + suffix
        else:
            final.writeTo(TARGET_TABLE).append()
            written = spark.sql(
                f"SELECT COUNT(*) FROM {TARGET_TABLE} WHERE file_name = '{file_name}'").first()[0]
            if written != rows_out:
                a['status'] = 'FAILED'
                a['notes'].append(f'ПОСЛЕ ЗАПИСИ в таблице {written} строк вместо {rows_out}, проверьте!')
            else:
                a['status'] = 'WRITTEN' + suffix
        return a
    finally:
        if df is not None:
            df.unpersist()
        raw.unpersist()


# ───────────── основной цикл ─────────────
paginator = s3.get_paginator('list_objects_v2')
keys = sorted(o['Key'] for p in paginator.paginate(Bucket=BUCKET, Prefix=PREFIX)
              for o in p.get('Contents', []) if o['Key'].endswith('.csv'))
print(f'Файлов {PREFIX}*.csv в бакете {BUCKET}: {len(keys)}')

audit = []
for i, key in enumerate(keys, 1):
    print('=' * 100)
    print(f'[{i}/{len(keys)}] {key}')
    try:
        res = process(key)
    except Exception as e:
        traceback.print_exc()
        res = {'file': key, 'status': 'FAILED', 'notes': [f'{type(e).__name__}: {e}'],
               'lines': None, 'rows_out': None, 'rejected': 0}
    audit.append(res)
    print(f"  → {res['status']} | записей данных в файле: {res.get('lines')} | к записи/записано: "
          f"{res.get('rows_out')} | отложено: {res.get('rejected')} {res['notes'] or ''}")

# ───────────── итоги ─────────────
print('\n' + '=' * 100)
print(f"{'файл':<44}{'статус':<22}{'в файле':>10}{'в Silver':>10}{'отложено':>10}  заметки")
for r in audit:
    print(f"{r['file']:<44}{r['status']:<22}{str(r.get('lines') or ''):>10}"
          f"{str(r.get('rows_out') or ''):>10}{str(r.get('rejected') or ''):>10}  {'; '.join(r['notes'])}")

by_status = {}
for r in audit:
    by_status[r['status']] = by_status.get(r['status'], 0) + 1
print('\nСТАТУСЫ:', by_status)
for st_name in ('FAILED', 'DUPLICATE', 'SKIPPED_PERIOD', 'EXCLUDED'):
    print(f'{st_name}:', [r['file'] for r in audit if r['status'] == st_name])
print('ОТЛОЖЕНО БИТЫХ СТРОК (см. s3://%s/_rejects/):' % BUCKET,
      {r['file']: r['rejected'] for r in audit if r.get('rejected')})

ts = datetime.now().strftime('%Y%m%d_%H%M%S')
s3.put_object(Bucket=BUCKET, Key=f"_audit/vernyi_{'dry' if DRY_RUN else 'load'}_{ts}.json",
              Body=json.dumps(audit, ensure_ascii=False, indent=1, default=str).encode('utf-8'))

failed = by_status.get('FAILED', 0)
spark.stop()
if failed:
    sys.exit(1)
print('✅ Верный: готово')
