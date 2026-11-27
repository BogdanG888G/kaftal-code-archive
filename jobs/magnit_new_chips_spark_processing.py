import os
import boto3
import traceback
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from datetime import datetime

# ============================================================
# SPARK SESSION
# ============================================================
spark = SparkSession.builder.appName("Iceberg Magnit NEW Chips ETL").getOrCreate()
print(f"✓ Версия Spark: {spark.version}")

# ============================================================
# S3 CLIENT
# ============================================================
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
)

# ============================================================
# КОНСТАНТЫ
# ============================================================
RAW_BUCKET = "raw"
FILE_PREFIX = "magnit_new_"
CSV_ENCODING = "UTF-8"

TARGET_TABLE = "iceberg.magnit_new_chips_silver.magnit_new_chips_sales"

SILVER_COLUMNS = [
    "year", "month", "month_num", "retail_chain",
    "store_code", "store_name", "format", "address",
    "category_level_1", "category_level_2", "category_level_3",
    "product_id", "product_name", "brand", "vendor", "barcode",
    "sales_quantity", "average_cost_price", "average_sell_price",
    "sales_amount_rub", "sales_cost_price",
    "file_name", "created_at", "updated_at", "period",
]

SILVER_TYPES = {
    "year": "int",
    "month": "string",
    "month_num": "int",
    "retail_chain": "string",
    "store_code": "string",
    "store_name": "string",
    "format": "string",
    "address": "string",
    "category_level_1": "string",
    "category_level_2": "string",
    "category_level_3": "string",
    "product_id": "string",
    "product_name": "string",
    "brand": "string",
    "vendor": "string",
    "barcode": "string",
    "sales_quantity": "double",
    "average_cost_price": "double",
    "average_sell_price": "double",
    "sales_amount_rub": "double",
    "sales_cost_price": "double",
    "file_name": "string",
    "created_at": "date",
    "updated_at": "date",
    "period": "date",
}

COLUMN_RENAME_MAP = {
    "Месяц": "month_num_raw",
    "Год": "year_raw",
    "Код": "store_code",
    "Название магазина": "store_name",
    "ФорматТТ": "format",
    "Адрес": "address",
    "Уровень 2": "category_level_1",
    "Уровень 3": "category_level_2",
    "Уровень 4": "category_level_3",
    "Код позиции": "product_id",
    "Наименование": "product_name",
    "Бренд": "brand",
    "Производитель": "vendor",
    "Штриховой код": "barcode",
    "Продажи в шт.": "sales_quantity_raw",
    "Себестоимость в руб.": "price_cost_raw",
    "Продажи в руб.": "price_sell_raw",
}

MONTH_NUM_TO_NAME = {
    1: "Январь",
    2: "Февраль",
    3: "Март",
    4: "Апрель",
    5: "Май",
    6: "Июнь",
    7: "Июль",
    8: "Август",
    9: "Сентябрь",
    10: "Октябрь",
    11: "Ноябрь",
    12: "Декабрь",
}

month_map_expr = F.create_map(
    *[item for pair in MONTH_NUM_TO_NAME.items() for item in (F.lit(pair[0]), F.lit(pair[1]))]
)

# ============================================================
# BOOTSTRAP: NAMESPACE + TABLE
# ============================================================
def ensure_namespace_and_table():
    print("Проверяем/создаём namespace и таблицу для Magnit NEW (чипсы)...")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.magnit_new_chips_silver")

    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
            year INT,
            month STRING,
            month_num INT,
            retail_chain STRING,
            store_code STRING,
            store_name STRING,
            format STRING,
            address STRING,
            category_level_1 STRING,
            category_level_2 STRING,
            category_level_3 STRING,
            product_id STRING,
            product_name STRING,
            brand STRING,
            vendor STRING,
            barcode STRING,
            sales_quantity DOUBLE,
            average_cost_price DOUBLE,
            average_sell_price DOUBLE,
            sales_amount_rub DOUBLE,
            sales_cost_price DOUBLE,
            file_name STRING,
            created_at DATE,
            updated_at DATE,
            period DATE
        )
        USING iceberg
        PARTITIONED BY (retail_chain, year, month)
        LOCATION 's3://warehouse/magnit_new_chips_silver/magnit_new_chips_sales'
    """)

    print("✓ Namespace и таблица Magnit NEW (чипсы) готовы")


try:
    ensure_namespace_and_table()
except Exception:
    print("❌ Ошибка bootstrap для magnit_new_chips_silver")
    traceback.print_exc()
    raise


# ============================================================
# ОСНОВНОЙ ЦИКЛ
# ============================================================
objects = s3.list_objects_v2(Bucket=RAW_BUCKET, Prefix=FILE_PREFIX)

if "Contents" not in objects:
    print(f"⚠ Нет файлов {FILE_PREFIX} в бакете {RAW_BUCKET}")
else:
    files = objects["Contents"]

    year_cr = datetime.now().year
    month_cr = datetime.now().month
    day_cr = datetime.now().day
    date_created = f"{year_cr}-{month_cr:02d}-{day_cr:02d}"

    for obj in files:
        file = obj["Key"]
        if not file.endswith(".csv"):
            continue

        # Только файлы БЕЗ пометки candies — те, что с candies, обрабатывает
        # кондитерская джоба magnit_new_spark_processing.py.
        if "candies" in file:
            print(f"⊘ {file}: candies — пропускаю (это для кондитерской джобы)")
            continue

        file_name = f"s3a://{RAW_BUCKET}/{file}"

        print("=" * 100)
        print(f"Обработка: {file_name}")
        print("=" * 100)

        df = spark.read \
            .option("header", "true") \
            .option("sep", ";") \
            .option("encoding", CSV_ENCODING) \
            .csv(file_name, inferSchema=False)

        print(f"✓ Прочитано строк: {df.count()}")
        print(f"Исходные колонки: {df.columns}")
        print("=" * 100)

        # ШАГ 1: Чистим BOM и пробелы в заголовках
        for old_name in df.columns:
            cleaned_name = old_name.replace("\ufeff", "").strip()
            if cleaned_name != old_name:
                df = df.withColumnRenamed(old_name, cleaned_name)

        # ШАГ 2: Переименование колонок
        for old_name in df.columns:
            new_name = COLUMN_RENAME_MAP.get(old_name)
            if new_name and new_name != old_name:
                df = df.withColumnRenamed(old_name, new_name)

        # ШАГ 3: Нормализация пустых строк
        for c in df.columns:
            df = df.withColumn(
                c,
                F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))
            )

        # ШАГ 4: Служебные поля
        df = df.withColumn("retail_chain", F.lit("Магнит"))
        df = df.withColumn("file_name", F.lit(file[:-4]))
        df = df.withColumn("created_at", F.lit(date_created))
        df = df.withColumn("updated_at", F.lit(date_created))

        # ШАГ 5: Месяц / год / период из самого файла
        df = df.withColumn("month_num", F.col("month_num_raw").cast("int"))
        df = df.withColumn("year", F.col("year_raw").cast("int"))
        df = df.withColumn("month", month_map_expr[F.col("month_num")])

        df = df.withColumn(
            "period",
            F.to_date(
                F.concat_ws(
                    "-",
                    F.col("year").cast("string"),
                    F.lpad(F.col("month_num").cast("string"), 2, "0"),
                    F.lit("01")
                )
            )
        )

        # ШАГ 6: Простая подготовка чисел
        for col_name in ["sales_quantity_raw", "price_cost_raw", "price_sell_raw"]:
            if col_name in df.columns:
                df = df.withColumn(
                    col_name,
                    F.regexp_replace(
                        F.regexp_replace(F.col(col_name).cast("string"), r"\s+", ""),
                        ",", "."
                    )
                )

        # ШАГ 7: Перенос raw-полей в silver-поля
        df = df.withColumn("sales_quantity", F.col("sales_quantity_raw"))
        df = df.withColumn("sales_cost_price", F.col("price_cost_raw"))
        df = df.withColumn("sales_amount_rub", F.col("price_sell_raw"))

        # ШАГ 8: Недостающие колонки
        remaining = set(SILVER_COLUMNS) - set(df.columns)
        print(f"Оставшиеся колонки (NULL): {remaining}")
        for col in remaining:
            df = df.withColumn(col, F.lit(None))

        # ШАГ 9: Каст типов
        for col_name in df.columns:
            dtype_str = SILVER_TYPES.get(col_name)
            if dtype_str:
                try:
                    df = df.withColumn(col_name, F.col(col_name).cast(dtype_str))
                except Exception as e:
                    print(f"  ⚠ {col_name}: {e}")

        print(f"Финальные колонки: {df.columns}")
        print("=" * 100)

        # ШАГ 10: Финальный датафрейм
        final_df = df.select(*SILVER_COLUMNS)

        # ШАГ 11: Средние цены
        final_df = final_df.withColumn(
            "average_sell_price",
            F.coalesce(
                F.col("average_sell_price"),
                F.when(
                    F.col("sales_quantity").isNotNull() & (F.col("sales_quantity") != 0),
                    F.col("sales_amount_rub") / F.col("sales_quantity")
                )
            )
        )

        final_df = final_df.withColumn(
            "average_cost_price",
            F.coalesce(
                F.col("average_cost_price"),
                F.when(
                    F.col("sales_quantity").isNotNull() & (F.col("sales_quantity") != 0),
                    F.col("sales_cost_price") / F.col("sales_quantity")
                )
            )
        )

        # ШАГ 12: Проверка дубликатов и запись
        try:
            res = spark.sql(f"""
                SELECT COUNT(*)
                FROM {TARGET_TABLE}
                WHERE file_name = '{file[:-4]}'
            """).first()
            file_exists = res[0] > 0
        except Exception:
            file_exists = False

        if not file_exists:
            rows = final_df.count()
            print(f"Записываем {rows} строк...")

            try:
                final_df.writeTo(TARGET_TABLE).append()
                print(f"✓ {file} → {rows} строк")
            except Exception:
                print(f"❌ Ошибка записи файла {file}")
                traceback.print_exc()
                raise
        else:
            print(f"⊘ {file} уже есть в таблице")

        print("=" * 100)
        print()

print("✅ Обработка Magnit NEW (чипсы) завершена!")
spark.stop()
