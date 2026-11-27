import os
import boto3
import traceback
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from datetime import datetime

spark = SparkSession.builder \
    .appName('Iceberg X5 ETL') \
    .getOrCreate()

print(f"✓ Версия Spark: {spark.version}")

# ============================================================
# S3 CLIENT
# ============================================================
s3 = boto3.client('s3',
                  endpoint_url='http://minio:9000',
                  aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                  aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"]
                 )

# ============================================================
# КОНСТАНТЫ
# ============================================================
TARGET_TABLE = 'iceberg.x5_silver.sales'

SILVER_COLUMNS = [
    'year', 'month', 'retail_chain',
    'district_name', 'region_name', 'city_name', 'address',
    'factory_code', 'factory_name',
    'product_category_2', 'product_category_3', 'product_category_4',
    'product_id', 'product_name', 'brand', 'vendor',
    'retailer', 'retailer_rc',
    'sales_quantity', 'sales_amount_rub', 'sales_cost_price',
    'average_cost_price', 'average_sell_price',
    'file_name', 'created_at', 'updated_at', 'period'
]

SILVER_TYPES = {
    'year': 'int', 'month': 'string', 'retail_chain': 'string',
    'district_name': 'string', 'region_name': 'string', 'city_name': 'string', 'address': 'string',
    'factory_code': 'string', 'factory_name': 'string',
    'product_category_2': 'string', 'product_category_3': 'string', 'product_category_4': 'string',
    'product_id': 'int', 'product_name': 'string', 'brand': 'string', 'vendor': 'string',
    'retailer': 'string', 'retailer_rc': 'string',
    'sales_quantity': 'int', 'sales_amount_rub': 'float', 'sales_cost_price': 'float',
    'average_cost_price': 'float', 'average_sell_price': 'float',
    'file_name': 'string', 'created_at': 'date', 'updated_at': 'date', 'period': 'date'
}

SQL_TYPE_MAP = {
    'int': 'INT',
    'string': 'STRING',
    'float': 'FLOAT',
    'date': 'DATE',
}

SILVER_MAPPING = {
    'Сеть': 'retail_chain',
    'Филиал': 'district_name',
    'Регион': 'region_name',
    'Город': 'city_name',
    'Адрес': 'address',
    'Завод': 'factory_code',
    'Завод2': 'factory_name',
    'Тов.иер.ур.2': 'product_category_2',
    'Тов.иер.ур.3': 'product_category_3',
    'Тов.иер.ур.4': 'product_category_4',
    'Материал': 'product_id',
    'Материал2': 'product_name',
    'Бренд': 'brand',
    'Вендор': 'vendor',
    'Основной поставщик': 'retailer',
    'Количество (без ед. изм.)': 'sales_quantity',
    'Оборот с НДС (без ед.изм.)': 'sales_amount_rub',
    'Общая себестоимость (с НДС) (без ед. изм.)': 'sales_cost_price',
    'Средняя цена по себестоимости (с НДС)': 'average_cost_price',
    'Средняя цена продажи (с НДС)': 'average_sell_price',
    'Поставщик склада (РЦ)': 'retailer_rc'
}

MONTH_MAPPING = {
    'january': 'Январь', 'february': 'Февраль', 'march': 'Март',
    'april': 'Апрель', 'may': 'Май', 'june': 'Июнь',
    'july': 'Июль', 'august': 'Август', 'september': 'Сентябрь',
    'october': 'Октябрь', 'november': 'Ноябрь', 'december': 'Декабрь'
}

MONTH_MAPPING_INT = {
    'Январь': 1, 'Февраль': 2, 'Март': 3,
    'Апрель': 4, 'Май': 5, 'Июнь': 6,
    'Июль': 7, 'Август': 8, 'Сентябрь': 9,
    'Октябрь': 10, 'Ноябрь': 11, 'Декабрь': 12
}

# ============================================================
# BOOTSTRAP: создаём namespace и таблицу, если их ещё нет
# ============================================================
def ensure_namespace_and_table():
    print("Проверяем/создаём namespace и таблицу для X5...")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.x5_silver")

    cols_ddl = ",\n            ".join(
        f"{col} {SQL_TYPE_MAP[SILVER_TYPES[col]]}" for col in SILVER_COLUMNS
    )

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            {cols_ddl}
        )
        USING iceberg
        PARTITIONED BY (retail_chain, year, month)
        LOCATION 's3://warehouse/x5_silver/sales'
    """)
    print("✓ Namespace и таблица X5 готовы")


try:
    ensure_namespace_and_table()
except Exception:
    print("❌ Ошибка bootstrap для x5_silver")
    traceback.print_exc()
    raise

# ============================================================
# ОСНОВНОЙ ЦИКЛ
# ============================================================
objects = s3.list_objects_v2(Bucket='raw', Prefix='x5_')

if 'Contents' not in objects:
    print("⚠ Нет файлов x5_ в бакете raw")
else:
    files = objects['Contents']

    year_cr = datetime.now().year
    month_cr = datetime.now().month
    day_cr = datetime.now().day
    date_created = f'{year_cr}-{month_cr:02d}-{day_cr:02d}'

    for obj in files:

        file = obj['Key']
        if not file.endswith('.csv'): continue

        file_name = f's3a://raw/{file}'

        print('=' * 100)
        print(f'Обработка: {file_name}')
        print('=' * 100)

        # X5 имеет хитрый формат — 2 строки заголовка
        df = spark.read.csv(file_name, sep=';')
        df = df.offset(1)  # пропускаем первую строку

        first_row = list(df.first())[:-1]
        df = df.offset(1)  # пропускаем ещё одну

        input_cols = [str(i) for i in first_row]
        df = df.select(df.columns[:-1])
        df = df.toDF(*input_cols)

        print(f'✓ Строк: {df.count()}')
        print(f'Колонки: {df.columns}')
        print('=' * 100)

        # ШАГ 1: Маппинг
        for column in df.columns:
            new_name = SILVER_MAPPING.get(column)
            if new_name:
                df = df.withColumnRenamed(column, new_name)

        # ШАГ 2: Служебные
        df = df.withColumn('file_name', F.lit(file[:-4]))
        df = df.withColumn('created_at', F.lit(date_created))
        df = df.withColumn('updated_at', F.lit(date_created))

        # ШАГ 3: Месяц и год из имени файла
        parts = file.split('_')
        month_str = MONTH_MAPPING.get(parts[1].lower())
        month_int = MONTH_MAPPING_INT.get(month_str)
        parsed_year = parts[2].replace('.csv', '')

        df = df.withColumn('month', F.lit(month_str))
        df = df.withColumn('year', F.lit(int(parsed_year)))
        period_done = datetime.strptime(f'{parsed_year}-{month_int}-01', '%Y-%m-%d')
        df = df.withColumn('period', F.lit(period_done))

        # ШАГ 4: Нормализация названий сетей
        if 'retail_chain' in df.columns:
            df = df.withColumn('retail_chain', F.regexp_replace(df['retail_chain'], 'Пятёрочка', 'Пятерочка'))
            df = df.withColumn('retail_chain', F.regexp_replace(df['retail_chain'], 'Перекрёсток', 'Перекресток'))
            df = df.withColumn('retail_chain', F.regexp_replace(df['retail_chain'], 'Перекрёсток-Джем', 'Перекресток'))

        # ШАГ 5: Запятые → точки
        for col_name in ['sales_amount_rub', 'sales_cost_price', 'average_cost_price', 'average_sell_price']:
            if col_name in df.columns:
                df = df.withColumn(col_name, F.regexp_replace(df[col_name], ',', '.'))

        # ШАГ 6: Недостающие колонки
        remaining_cols = set(SILVER_COLUMNS) - set(df.columns)
        print(f'NULL колонки: {remaining_cols}')

        if 'retail_chain' not in df.columns:
            df = df.withColumn('retail_chain', F.lit(parts[0]))

        for column in remaining_cols:
            df = df.withColumn(column, F.lit(None))

        # ШАГ 7: Типы
        for column in df.columns:
            dtype_str = SILVER_TYPES.get(column)
            if dtype_str:
                try:
                    df = df.withColumn(column, df[column].cast(dtype_str))
                except Exception as e:
                    print(f"  ⚠ {column}: {e}")

        print(f'Финальные колонки: {df.columns}')
        print('=' * 100)

        # ШАГ 8: Финальный датафрейм + фильтрация
        final_df = df.select(*SILVER_COLUMNS)

        final_df = final_df.filter(
            df['sales_quantity'].isNotNull() & (df['sales_quantity'] > 0)
        ).filter(
            df['sales_amount_rub'].isNotNull() & (df['sales_amount_rub'] > 0)
        ).filter(
            df['sales_cost_price'].isNotNull() & (df['sales_cost_price'] > 0)
        )

        # ШАГ 9: Средние цены
        final_df = final_df.withColumn(
            'average_cost_price',
            F.coalesce(
                df['average_cost_price'],
                F.when(df['sales_quantity'].isNotNull() & (df['sales_quantity'] > 0),
                     df['sales_cost_price'] / df['sales_quantity'])
            )
        ).withColumn(
            'average_sell_price',
            F.coalesce(
                df['average_sell_price'],
                F.when(df['sales_quantity'].isNotNull() & (df['sales_quantity'] > 0),
                     df['sales_amount_rub'] / df['sales_quantity'])
            )
        )


        # ШАГ 10: Запись (таблица уже создана bootstrap'ом в начале джобы)
        try:
            res = spark.sql(f"SELECT COUNT(*) FROM {TARGET_TABLE} WHERE file_name = '{file[:-4]}'").first()
            file_exists = res[0] > 0
        except:
            file_exists = False

        if not file_exists:
            rows = final_df.count()
            print(f'Записываем {rows} строк...')
            final_df.writeTo(TARGET_TABLE).append()
            print(f'✓ {file} → {rows} строк')
        else:
            print(f'⊘ {file} уже есть')

        print('=' * 100)
        print()

print('✅ Обработка X5 завершена!')