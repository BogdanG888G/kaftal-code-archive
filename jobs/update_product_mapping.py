"""
Обновление справочника товаров из Iceberg → ClickHouse
"""
import os
import re
import traceback
import pandas as pd
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
import clickhouse_connect
from datetime import datetime

# ============================================================
# SPARK SESSION
# ============================================================
spark = SparkSession.builder.appName("Update Product Mapping").getOrCreate()

print(f"✓ Spark: {spark.version}")
print(f"✓ Время запуска: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

# ============================================================
# КОНСТАНТЫ
# ============================================================
TABLES = [
    ("aushan_chips_silver", "iceberg.aushan_chips_silver.sales"),
    ("bristol_silver",     "iceberg.bristol_silver.sales"),
    ("diksi_silver",       "iceberg.diksi_silver.sales"),
    ("lenta_silver",       "iceberg.lenta_silver.sales"),
    ("magnit_chips_silver", "iceberg.magnit_chips_silver.sales"),
    ("okey_silver",        "iceberg.okey_silver.sales"),
    ("perekrestok_silver", "iceberg.perekrestok_silver.sales"),
    ("pyaterochka_silver", "iceberg.pyaterochka_silver.sales"),
    ("redwhite_silver",    "iceberg.redwhite_silver.sales"),
    ("vernyi_silver",      "iceberg.vernyi_silver.sales"),
    ("x5_silver",          "iceberg.x5_silver.sales"),
    ("magnit_new_silver",  "iceberg.magnit_new_chips_silver.magnit_new_chips_sales"),
    ("samokat_silver",     "iceberg.samokat_silver.samokat_sales"),
    ("globus_silver",      "iceberg.globus_silver.sales"),
    ("svetofor_silver",    "iceberg.svetofor_silver.sales"),
]

CLICKHOUSE_HOST = "clickhouse"
CLICKHOUSE_PORT = 8123
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "admin")
CLICKHOUSE_PASSWORD = os.environ["CLICKHOUSE_PASSWORD"]
CLICKHOUSE_DB = "default"
CLICKHOUSE_TABLE = "product_mapping"

JUNK_FILTERS = ["тест", "test", "удалить", "delete", "xxx", "---"]
MIN_NAME_LENGTH = 3


# ============================================================
# АВТОРАЗМЕТКА (чипсы/снеки): бренд/тип/упаковка/вкус/вес по ключевым словам
# и по словарям брендов/вкусов, собранным из уже размеченных строк справочника.
# Кондитерку (конфеты, шоколад, вафли и т.п.) не трогаем — она не из этого профиля.
# ============================================================
CONFECTIONERY_RE = re.compile(
    r"конфет|шоколад(?!.{0,15}чипс)|вафл|мармелад|карамель|суфле|пряник|зефир|батончик"
    r"|печень|пирожн|сухар|гренк|кекс|\bторт\b|пастил|драже|леденец|жевательн|яйцо\s*шок"
    r"|какао|мороженое|пряж|жвачк",
    re.IGNORECASE,
)
CHIPS_HINT_RE = re.compile(r"чипс|chips|crisp|потато|potato", re.IGNORECASE)

# ───── базовые словари брендов/вкусов (из ручной разметки) ─────
# Чтобы джоба узнавала бренды/вкусы даже на пустой таблице (на первом запуске словарь
# из ClickHouse ещё пустой), держим стартовый список прямо в коде; build_dictionaries()
# потом дополняет его тем, что уже размечено в самой таблице (и ручной, и прошлой авторазметкой).
BRANDS_STATIC = ['0 каллорий', '5D', 'AMICA CHIPS', 'Azar', 'BIO', 'BRUNCHERS', 'BRUTO', 'Big Bon', 'Binggrae', 'BombBar', 'Bon Giorno', 'Bruto', 'By Баста', 'CATCH YU MI', 'COSTA COCOSTA', 'Carambas', 'Catch Yu Mi', 'Cheers', "Cheesl's", 'Cheetos', "Chill's", 'Chizzpa', 'Crunchips', 'Delicados', 'Deluna', 'Don ShellDon', 'Doritos', 'Dos Amigos', 'Dr. Korner', 'Dr.Diesel', 'Drive', 'EL VALLE', 'ESTRELLA', 'Easy Peasy', 'Flat Food', 'Fox', 'Free', 'Free Ride', 'Fry’s', 'Golden Life', 'Grabbs', 'Grizzon', 'Gross', 'Haichao', 'Hammock', 'Happy Crisp', 'Holy Corn', 'Just Brutal', 'Kixx!', 'Koike-Ya', 'Kracks', 'Lava A4 Lava', "Lay's", 'Lit Energy', 'Lorenz', 'MINIFREE', 'Macguffin', 'Mega Chips', 'Mission', 'Mister Potato', 'Mojno', 'MultiChips', 'Myreal', 'NORIS', 'Naariyal', 'Naitori', 'Natur Chips', 'Naturals', 'New Фри', 'Nongshim', 'Organique', 'PAPA NACHOS', 'Pan Pan', 'Papas', 'Pata', 'Pattes', 'Peacer', 'Peke', 'Pomsticks', 'Poptato', 'Prawn Crackers', 'Pringles', 'REAL TANG', 'Real Chips', 'Reeel', 'Relish', 'Rice Up!', 'SELECO', 'SOLONINA', 'SPAR', 'Salto', 'San Carlo', 'San Martin', 'Savoursmiths', 'Sen Soy', 'Shuyangyang', 'Snackgold', 'St-Suntein', 'Sublime', 'Super Fudgio', 'Tamarind House', 'Terloika', 'Toss', 'Twister', 'Ulker', 'Vah!', 'Vast', 'Wheels', 'Xiaowangzi', 'YamChip', 'Yamayoshi', 'Yamchip', 'Yohyo Bao', 'Zomбаки', 'АШАН Красная птица', 'Без бренда', 'Берестейский пекарь', 'Бульба chips', 'Вкус & Польза', 'Вкусы Мира', 'Деликат', 'Деревенские чипсы', 'Евроснек', 'Зелёная Линия', 'Золотая Картошка', 'Из Арктики', 'КРАШ ЛАВАШ', 'Каждый день', 'Король вкуса', 'Лайк', 'Лайк ЧИПС', 'Лутовские', 'Лучок', 'М2', 'Маркет', 'Матяш', 'Мир сухофруктов', 'Мира', 'Московский Картофель', 'Московский картофель', 'Моя цена', "О'кей", 'Онега', 'От Винта!', 'От Мартина', 'От винта!', 'Пакет Картошки', 'Пакет картошки', 'Премьер', 'РОЗОВЫЕ ЧИПСЫ', 'Роблоксеры', 'Русскарт', 'Русская Картошка', 'Русская картошка', 'СырBall', 'Флайчипсы', 'Фрутсы', 'Хрустящий Картофель', 'Хрустящий картофель', 'Чим-Чим', 'Чипсоны', 'Эу, Пацан!', 'ЯБЛОКОВ']

FLAVORS_STATIC = ['BBQ', 'Абрикос', 'Авокадо', 'Аджика', 'Апельсин', 'Ароматные драники', 'Ассорти', 'Африканская Чакалака', 'Африканская чакалака', 'Бальзамический уксус', 'Банан жареный', 'Барбекю', 'Барбекю на гриле', 'Барбекю-соль', 'Бекон', 'Белые грибы', 'Белые грибы в сливочном соусе', 'Бешбармак', 'Боровики', 'Бразильский чураско', 'Бразильский чураско/Грибная пицца', 'Бри и оливки', 'Бургер воппер', 'Вареные раки', 'Васаби', 'Васаби и говядина', 'Вишневая креветка', 'Вишня', 'Вяленые томаты и базилик', 'Говядина', 'Говядина и черный перец', 'Говядина с луком', 'Горошек', 'Горчица', 'Гребешки в сливочном соусе', 'Греческий салат/Фокачча', 'Грибная пицца', 'Грибы', 'Грибы в сливочном соусе', 'Грозный лобстер', 'Груша', 'Гуакомоле', 'Дижонская горчица', 'Жареная курица', 'Жареная перепелка', 'Жареные лисички и сметана', 'Жареные рыжики', 'Замороженное сало с чесноком', 'Запеченное мясо', 'Запеченный камамбер с грушей', 'Зеленый лук', 'Зеленый перец', 'Игристое', 'Индейка', 'Инжир', 'Йогурт и зелень', 'Йогурт и травы', 'Йогурт с прованскими травами', 'Йодированная соль', 'Кальмар', 'Камамбера с розмарином', 'Камчатский краб', 'Капучино', 'Караси в сметане', 'Карпаччо', 'Карри', 'Карри и лемонграсс', 'Кесадилья', 'Кетчуп', 'Кимчи', 'Клубника', 'Клюква', 'Кокос', 'Колбаски', 'Колбаски по-охотничьи', 'Колбаски с чесноком', 'Колбаски чили', 'Консоме и говядина', 'Копченый лосось', 'Краб', 'Краб с черным перцем', 'Красная икра', 'Красное белое вино', 'Красный перец', 'Креветка', 'Креветка в белом вине', 'Креветка и вассаби', 'Креветки', 'Кунжкт', 'Кунжут', 'Куриные крылышки', 'Курица', 'Лайм', 'Лайм и перец', 'Лангустины по-французски', 'Латте', 'Лимон и базилик', 'Лисички', 'Лисички в сметане', 'Лисички со сметаной', 'Лобстер', 'Лосось', 'Лосось в сливочном соусе', 'Лосось/Сметана и лук', 'Лук', 'Майонез', 'Малина', 'Малосольные огурцы', 'Малосольный огрурец', 'Маракуйя', 'Маринованные огурцы', 'Маринованные томаты', 'Масло', 'Масло и перец', 'Матча', 'Мексика', 'Мидии', 'Морская капуста', 'Морская соль', 'Морская соль и перец', 'Морские водоросли', 'Морские водоросли и мясо', 'Моцарелла с песто', 'Мурманские креветки', 'Мусс из лосося', 'Мясо на углях', 'Норвежский лобстер', 'Обжаренные морские водоросли', 'Огурец', 'Огурцы малосольные', 'Огурчики с укропом', 'Оливки и орегано', 'Оливки и паприка', 'Оливковое масло', 'Оливковое масло и розмарин', 'Омар', 'Осетрина', 'Острая креветка', 'Острая сальса', 'Острые', 'Острые крылышки', 'Острый лимон и краб', 'Острый соус', 'Паприка', 'Паприка и чили', 'Пармезан', 'Пельмени', 'Перец', 'Персик', 'Персик и клубника', 'Песто', 'Пикантная сальса', 'Пикантная чакалака', 'Пицца', 'Прованские травы', 'Прошутто', 'Пряная креветка', 'Пряная паприка', 'Пряные томаты', 'Раки', 'Рамен с кимчи', 'Ранч', 'Ребрышки барбекю', 'Ребрышки гриль', 'Розмарин', 'Розовая гималайская соль', 'Розовый перец', 'Розовый перец и соль', 'Ролл с креветкой и васаби', 'Ростбиф', 'Ростбиф с хреном', 'Рулька по-баварски', 'Рыжики', 'С горохом/фасолью и киноа', 'С кусочками оливок и паприкой', 'С луком, гималайской солью и черным молотым перцем', 'С оливками и паприкой', 'С солью пустыни', 'С томатом и оливками', 'С томатом и укропом', 'С уксусом', 'С\xa0морской солью чёрным и зелёным перцем', 'Салат оливье', 'Сало с чесноком', 'Сальса', 'Сальса-халапеньо', 'Свекла', 'Сладкий', 'Сладкий тайский перец', 'Сладкий тайский чили', 'Сладкий чили', 'Сладко-острый соус', 'Сливочная карамель', 'Сливочное масло-укроп', 'Сметана', 'Сметана и зелень', 'Сметана и зелнь', 'Сметана и лук', 'Сметана и лук/Паприка', 'Сметана и перец', 'Сметана и петрушка', 'Сметана и репчатый лук', 'Сметана и специи', 'Сметана и травы', 'Сметана и укроп', 'Сметана с луком', 'Сметена и лук', 'Смтана и лук', 'Со вкусом оливкового масла и гималайской розовой солью', 'Соевый соус', 'Соевый соус и васаби', 'Соленые грузди', 'Соль', 'Соль и перец', 'Соль и розовый перец', 'Соль и уксус', 'Соль и черный перец', 'Соль/Чеснок-паприка', 'Соус', 'Соус 1000 островов', 'Соус Ранч', 'Стейк', 'Стейк из лосося', 'Стейк на углях', 'Стейк с черным перцем', 'Суши с креветкой', 'Сыр', 'Сычуаньский вайб', 'Сычуаньский перец', 'Тайские пряностит', 'Тайский кисло-сладкий соус чили', 'Тайский острый сладкий перец', 'Тайский перец', 'Тайский соус', 'Тако', 'Тако с морепродуктами', 'Тако с сальсой', 'Терияки', 'Техасский соус барбекю', 'Тикка Масала', 'Том Ям', 'Том ям', 'Томат', 'Томат и зелень', 'Томат и оливки', 'Томат и паприка', 'Томат со специями', 'Томаты и базилик', 'Трюфель и пармезан', 'Трюфель и сыр', 'Тушенка', 'Укроп', 'Утка по-пекински', 'Филадельфия', 'Фо бо', 'Хамон', 'Хачапури', 'Холодец', 'Холодец и хрен', 'Хрен', 'Хрустящие ребрышки', 'Цитрусовый Юдзу', 'Чеддер/Томаты и паприка', 'Черная икра', 'Черные травы', 'Черный перец и гималайская соль', 'Черный перец и краб', 'Черный перец и соль', 'Чеснок и травы', 'Чесночные', 'Чизкейк и перец чили', 'Чили', 'Чили и лайм', 'Чили и тако', 'Чоризо', 'Чёрный перец и морская соль', 'Чёрный трюфель', 'Шаурма', 'Шашлык', 'Шоколад', 'Шоколад с фундуком', 'Шоколадные тропики', 'Шпроты', 'Яблоки в карамели', 'Яблоко', 'Ягель', 'белые грибы и сливочный соус', 'гамбургер', 'сливочное масло-укроп']

# алиасы — кириллическая транслитерация/опечатки латинских брендов, которые НЕ ловятся
# прямым вхождением подстроки (например "Лэйс"/"Лейс" вместо "Lay's")
BRAND_ALIASES = {
    "лейс": "Lay's", "лэйс": "Lay's", "лейз": "Lay's", "лэйз": "Lay's", "лейс'": "Lay's",
    "lays": "Lay's", "lay s": "Lay's",
    "5д": "5D",
    "принглс": "Pringles", "принглес": "Pringles",
    "читос": "Cheetos", "чиитос": "Cheetos",
    "бруто": "Bruto",
    "дп дизель": "Dr.Diesel", "диесел": "Dr.Diesel",
}

CHIP_TYPE_RULES = [
    (re.compile(r"мор(ск|с\.)|нори|наитори|naitori|водорос", re.I), "Морские"),
    (re.compile(r"кукуруз.{0,15}рис|рис.{0,15}кукуруз", re.I), "Кукурузно-рисовые чипсы"),
    (re.compile(r"картофел.{0,15}пшен|пшен.{0,15}картофел", re.I), "Пшенично-картофельные"),
    (re.compile(r"батат", re.I), "Чипсы из батата"),
    (re.compile(r"лаваш", re.I), "Чипсы из лаваша"),
    (re.compile(r"нут\b|нутов", re.I), "Нутовые чипсы"),
    (re.compile(r"кревет", re.I), "Креветочные чипсы"),
    (re.compile(r"лук.{0,10}кольц|кольц.{0,10}лук", re.I), "Луковые кольца"),
    (re.compile(r"картофел.{0,15}соломк|соломк.{0,15}картофел", re.I), "Картофельная соломка"),
    (re.compile(r"пластин", re.I), "Пластинки"),
    (re.compile(r"флайчипс", re.I), "Флайчипсы"),
    (re.compile(r"хлебн|из хлеба", re.I), "Хлебные чипсы"),
    (re.compile(r"шоколад", re.I), "Шоколадные чипсы"),
    (re.compile(r"кукуруз.{0,10}шарик", re.I), "Кукурузные шарики"),
    (re.compile(r"кукуруз.{0,10}палоч", re.I), "Кукурузные палочки"),
    (re.compile(r"пшенич", re.I), "Пшеничные чипсы"),
    (re.compile(r"рисов", re.I), "Рисовые чипсы"),
    (re.compile(r"кукуруз", re.I), "Кукурузные чипсы"),
    (re.compile(r"овощн|из овощей|свекл|морков", re.I), "Овощные"),
    (re.compile(r"картофел|потат|potato", re.I), "Картофельные чипсы"),
]

PACKAGE_RULES = [
    (re.compile(r"\bтуб[аеы]\b|\btube\b", re.I), "Туба"),
    (re.compile(r"коробк", re.I), "Коробка"),
    (re.compile(r"\bбанк[аеи]\b", re.I), "Банка"),
    (re.compile(r"пластин", re.I), "Пластины"),
    (re.compile(r"\bбакет\b", re.I), "Бакет"),
]

WEIGHT_RE = re.compile(r"(\d+(?:[.,]\d+)?)\s*(кг|kg|г|гр|g)\b", re.IGNORECASE)


def norm(s):
    if s is None:
        return ""
    s = str(s).strip().lower().replace("\xa0", " ").replace("ё", "е")
    return re.sub(r"\s+", " ", s)


BRAND_ALIASES_NORM = [(norm(k), v) for k, v in BRAND_ALIASES.items()]


def build_dictionaries(client):
    """Берём бренды/вкусы: стартово — из статических списков (собраны из ручной разметки
    заранее, чтобы работало даже на пустой таблице), плюс дозагружаем всё, что уже
    накопилось в самой таблице (ручная разметка + прошлая авторазметка) — так словари
    растут сами по себе, по мере того как товары доразмечивают руками в ClickHouse."""
    brands = set(BRANDS_STATIC)
    flavors = set(FLAVORS_STATIC)

    try:
        labeled = client.query_df(f"""
            SELECT DISTINCT brand_manual, flavor_manual
            FROM {CLICKHOUSE_TABLE}
            WHERE brand_manual != '' OR flavor_manual != ''
        """)
        # на пустой таблице (ещё ни одной размеченной строки) clickhouse_connect
        # возвращает DataFrame без колонок вообще — тогда просто нечего добавлять
        if not labeled.empty and "brand_manual" in labeled.columns:
            brands |= {b.strip() for b in labeled["brand_manual"].dropna() if b and b.strip()}
            flavors |= {f.strip() for f in labeled["flavor_manual"].dropna()
                        if f and len(f.strip()) >= 3}
    except Exception as e:
        print(f"  ⚠ не удалось подтянуть доп. бренды/вкусы из таблицы: {str(e)[:120]}")

    brands_norm = sorted([(norm(b), b) for b in brands], key=lambda x: len(x[0]), reverse=True)
    flavors_norm = sorted([(norm(f), f) for f in flavors], key=lambda x: len(x[0]), reverse=True)
    return brands_norm, flavors_norm


def guess_weight(name_norm):
    m = WEIGHT_RE.search(name_norm)
    if not m:
        return None
    val = float(m.group(1).replace(",", "."))
    unit = m.group(2).lower()
    if unit in ("кг", "kg"):
        val *= 1000
    return round(val, 1)


def guess_brand(name_norm, brands_norm):
    for b_norm, b_orig in brands_norm:
        if b_norm and b_norm in name_norm:
            return b_orig
    # кириллическая транслитерация латинских брендов ("Лэйс" -> Lay's, "5д" -> 5D)
    for a_norm, canonical in BRAND_ALIASES_NORM:
        if a_norm and a_norm in name_norm:
            return canonical
    return None


def guess_flavor(name_norm, flavors_norm):
    for f_norm, f_orig in flavors_norm:
        if f_norm in name_norm:
            return f_orig
    return None


def guess_chip_type(name_norm):
    for rx, val in CHIP_TYPE_RULES:
        if rx.search(name_norm):
            return val
    # отдельно сокращение "карт" без "офель" (частый формат мерч.кодов:
    # "00945631 ЧИПСЫ КАРТ CHAKA СМЕТАНА/ЗЕЛЕНЬ М/У 110Г") — только рядом со словом "чипс",
    # чтобы не ловить случайные "карта"/"карточка" и т.п.
    if "чипс" in name_norm and re.search(r"\bкарт\b", name_norm):
        return "Картофельные чипсы"
    return None


def guess_package(name_norm):
    for rx, val in PACKAGE_RULES:
        if rx.search(name_norm):
            return val
    return "Пакет"  # дефолт — самый частый вариант упаковки


# бренды, у которых основная линейка НЕ картофельная (кукуруза/рис/морские водоросли и т.п.) —
# для них нельзя дефолтить chip_type в "Картофельные чипсы" просто по наличию слова "чипсы"
NON_POTATO_BRANDS_NORM = {norm(b) for b in [
    "Cheetos", "Doritos", "Naitori", "NORIS", "Holy Corn", "Rice Up!", "Prawn Crackers",
    "Sen Soy", "Naariyal", "Nongshim", "YamChip", "Yamchip", "Yamayoshi", "Koike-Ya",
]}


def _clean(v):
    """pandas отдаёт NaN/None для пустых значений из Spark — приводим к чистому
    непустому str либо None."""
    if v is None:
        return None
    try:
        import math
        if isinstance(v, float) and math.isnan(v):
            return None
    except Exception:
        pass
    s = str(v).strip()
    return s if s and s.lower() not in ("nan", "none", "null") else None


def auto_label_row(name, brands_norm, flavors_norm, source_brand=None, source_flavor=None,
                    source_category=None):
    """Возвращает (brand, chip_type, package, flavor, weight, label_source).

    В справочник идут ВСЕ product_name без исключений (дальше с ними сам решает человек) —
    тип/упаковку чипсов проставляем только для похожих на чипсы товаров, а бренд/вкус
    проставляем всегда, если он реально есть (из источника или находится в названии);
    если зацепки нет — поле просто остаётся пустым, ничего не выдумываем."""
    n = norm(name)
    # категория из источника (product_category_2..5) добавляется к тексту для классификации —
    # так ловим, например, товары без слова "чипсы" в названии, но с явной категорией "Чипсы"
    cat = _clean(source_category) or ""
    n_with_cat = norm(f"{name} {cat}")

    is_confectionery = bool(CONFECTIONERY_RE.search(n_with_cat)) and not CHIPS_HINT_RE.search(n_with_cat)
    chip_type = None if is_confectionery else guess_chip_type(n_with_cat)

    src_brand = _clean(source_brand)
    brand = src_brand or guess_brand(n, brands_norm) or ""
    brand_from_source = bool(src_brand)

    # бренд узнан, прямого указания на вид чипсов в названии/категории нет, но слово "чипсы"/"crisp" есть —
    # у подавляющего большинства брендов в справочнике основная линейка картофельная
    if (not is_confectionery and chip_type is None and brand
            and norm(brand) not in NON_POTATO_BRANDS_NORM and CHIPS_HINT_RE.search(n_with_cat)):
        chip_type = "Картофельные чипсы"

    looks_like_chips = (not is_confectionery) and (bool(CHIPS_HINT_RE.search(n_with_cat)) or chip_type is not None)

    src_flavor = _clean(source_flavor)
    flavor = src_flavor or guess_flavor(n, flavors_norm) or ""
    flavor_from_source = bool(src_flavor)

    weight = guess_weight(n)
    package = guess_package(n) if looks_like_chips else None

    if brand_from_source or flavor_from_source:
        source = "source"
    elif brand or flavor or weight or (looks_like_chips and chip_type):
        source = "auto"
    else:
        source = "empty"

    return (brand or "", (chip_type or "") if looks_like_chips else "", package or "", flavor or "",
            (weight or 0.0), source)


# ============================================================
# ХЕЛПЕРЫ
# ============================================================
def get_products_from_table(table_name: str):
    """Тянем не только product_name, но и бренд/вкус/категорию — если в конкретной
    silver-таблице есть такие колонки (у Магнита/Пятёрочки/Перекрёстка/X5 они есть —
    'brand', 'vendor', 'flavor', 'product_category_2..5'), берём их готовыми из
    источника вместо того, чтобы угадывать по тексту названия."""
    try:
        cols = set(spark.table(table_name).schema.fieldNames())
    except Exception as e:
        print(f"  ⚠ {table_name}: ошибка — {str(e)[:80]}")
        return None, 0

    # бренд: предпочитаем явную колонку brand, если она пустая — берём vendor
    # (у части сетей, напр. Магнит, под vendor фактически лежит название бренда/СТМ)
    if "brand" in cols and "vendor" in cols:
        brand_expr = "COALESCE(NULLIF(TRIM(brand), ''), NULLIF(TRIM(vendor), ''))"
    elif "brand" in cols:
        brand_expr = "NULLIF(TRIM(brand), '')"
    elif "vendor" in cols:
        brand_expr = "NULLIF(TRIM(vendor), '')"
    else:
        brand_expr = "CAST(NULL AS STRING)"

    flavor_expr = "NULLIF(TRIM(flavor), '')" if "flavor" in cols else "CAST(NULL AS STRING)"

    cat_cols = [c for c in ("product_category_2", "product_category_3",
                             "product_category_4", "product_category_5") if c in cols]
    if cat_cols:
        cat_expr = "concat_ws(' ', " + ", ".join(f"COALESCE({c}, '')" for c in cat_cols) + ")"
    else:
        cat_expr = "CAST('' AS STRING)"

    try:
        df = spark.sql(f"""
            SELECT
                product_name,
                MAX({brand_expr}) AS source_brand,
                MAX({flavor_expr}) AS source_flavor,
                MAX({cat_expr}) AS source_category
            FROM {table_name}
            WHERE product_name IS NOT NULL
              AND TRIM(product_name) != ''
            GROUP BY product_name
        """)
        count = df.count()
        return df, count
    except Exception as e:
        print(f"  ⚠ {table_name}: ошибка — {str(e)[:80]}")
        return None, 0


def clean_products(df):
    df = df.filter(F.col("product_name").isNotNull())
    df = df.filter(F.trim(F.col("product_name")) != "")
    df = df.filter(F.length(F.trim(F.col("product_name"))) > MIN_NAME_LENGTH)

    for junk in JUNK_FILTERS:
        df = df.filter(~F.lower(F.col("product_name")).contains(junk))

    # один и тот же товар мог прийти из нескольких сетей — схлопываем по имени,
    # но бренд/вкус/категорию берём первые непустые среди всех совпадений
    df = (df.groupBy("product_name")
            .agg(F.first("source_brand", ignorenulls=True).alias("source_brand"),
                 F.first("source_flavor", ignorenulls=True).alias("source_flavor"),
                 F.first("source_category", ignorenulls=True).alias("source_category")))
    return df


def ensure_clickhouse_table(client):
    client.command(f"""
        CREATE TABLE IF NOT EXISTS {CLICKHOUSE_TABLE} (
            original_name   String,
            brand_manual    String      DEFAULT '',
            chip_type_manual String     DEFAULT '',
            package_manual  String      DEFAULT '',
            flavor_manual   String      DEFAULT '',
            weight_manual   Float64     DEFAULT 0.0,
            label_source    String      DEFAULT '',
            created_at      DateTime    DEFAULT now(),
            updated_at      DateTime    DEFAULT now()
        )
        ENGINE = MergeTree()
        ORDER BY original_name
    """)
    # на случай, если таблица создавалась раньше без колонки label_source
    client.command(f"ALTER TABLE {CLICKHOUSE_TABLE} ADD COLUMN IF NOT EXISTS label_source String DEFAULT ''")
    print(f"✓ Таблица {CLICKHOUSE_TABLE} проверена/создана")


# ============================================================
# СБОР ТОВАРОВ ИЗ ВСЕХ СЕТЕЙ
# ============================================================
print("\n" + "=" * 80)
print("СБОР УНИКАЛЬНЫХ ТОВАРОВ ИЗ ВСЕХ СЕТЕЙ")
print("=" * 80)

all_products = None
stats = {}

for name, table in TABLES:
    df, count = get_products_from_table(table)

    if df is not None and count > 0:
        stats[name] = count
        print(f"  ✓ {name}: {count:,} уникальных товаров")

        if all_products is None:
            all_products = df
        else:
            all_products = all_products.unionByName(df)
    else:
        stats[name] = 0
        print(f"  ⊘ {name}: нет данных или таблица недоступна")

# ============================================================
# ОБРАБОТКА
# ============================================================
print("\n" + "=" * 80)
print("ОБРАБОТКА ДАННЫХ")
print("=" * 80)

if all_products is None:
    print("⚠ Нет данных для обработки!")
    spark.stop()
    raise SystemExit(0)

all_products = clean_products(all_products)
total_unique = all_products.count()
print(f"✓ Уникальных товаров после очистки: {total_unique:,}")

print("\nСтатистика по сетям:")
for name, cnt in stats.items():
    status = f"{cnt:,}" if cnt > 0 else "—"
    print(f"  • {name}: {status}")

new_names_pd = all_products.toPandas()
new_names_pd = new_names_pd.dropna(subset=["product_name"])
new_names_pd["original_name"] = new_names_pd["product_name"].astype(str).str.strip()
new_names_pd = new_names_pd.drop(columns=["product_name"])

new_names_pd = new_names_pd[~new_names_pd["original_name"].isin(["nan", "None", "", "NULL"])]
new_names_pd = new_names_pd[new_names_pd["original_name"].str.len() > MIN_NAME_LENGTH]
new_names_pd = new_names_pd.drop_duplicates(subset=["original_name"])

print(f"✓ После финальной очистки: {len(new_names_pd):,} товаров")

# ============================================================
# ЗАПИСЬ В CLICKHOUSE
# ============================================================
print("\n" + "=" * 80)
print("ЗАПИСЬ В CLICKHOUSE")
print("=" * 80)

try:
    client = clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB,
        connect_timeout=30,
        send_receive_timeout=60,
    )
    print("✓ Подключение к ClickHouse установлено")

    ensure_clickhouse_table(client)

    existing_df = client.query_df(
        f"SELECT DISTINCT original_name FROM {CLICKHOUSE_TABLE}"
    )
    existing_names = (
        set(existing_df["original_name"].tolist())
        if not existing_df.empty
        else set()
    )
    print(f"✓ Существующих товаров в справочнике: {len(existing_names):,}")

    new_ones = new_names_pd[~new_names_pd["original_name"].isin(existing_names)].copy()
    cnt_new = len(new_ones)
    print(f"✓ Новых товаров для добавления: {cnt_new:,}")

    if cnt_new > 0:
        # ───── авторазметка новых товаров (чипсы/снеки) ─────
        brands_norm, flavors_norm = build_dictionaries(client)
        print(f"✓ Словари для авторазметки: {len(brands_norm)} брендов, {len(flavors_norm)} вкусов")

        labeled = new_ones.apply(
            lambda r: auto_label_row(
                r["original_name"], brands_norm, flavors_norm,
                source_brand=r.get("source_brand"),
                source_flavor=r.get("source_flavor"),
                source_category=r.get("source_category"),
            ), axis=1
        )
        (new_ones["brand_manual"], new_ones["chip_type_manual"],
         new_ones["package_manual"], new_ones["flavor_manual"],
         new_ones["weight_manual"], new_ones["label_source"]) = zip(*labeled)
        new_ones = new_ones.drop(columns=["source_brand", "source_flavor", "source_category"],
                                  errors="ignore")

        n_source = (new_ones["label_source"] == "source").sum()
        n_auto = (new_ones["label_source"] == "auto").sum()
        n_empty = (new_ones["label_source"] == "empty").sum()
        n_potato = (new_ones["chip_type_manual"] == "Картофельные чипсы").sum()
        print(f"  из них бренд/вкус взят готовым из источника: {n_source:,}")
        print(f"  размечено по тексту названия (эвристика): {n_auto:,}")
        print(f"  совсем без зацепок (пустые поля, но товар сохранён): {n_empty:,}")
        print(f"  из них картофельных чипсов: {n_potato:,}")

        # в справочник кладём ВСЕ product_name без исключений — дальше сам решишь,
        # что с ними делать; тип/упаковку/бренд/вкус проставляем, где получилось
        # колонки в ClickHouse не Nullable — None/NaN вставить нельзя, заменяем на пустые значения
        for c in ["original_name", "brand_manual", "chip_type_manual",
                  "package_manual", "flavor_manual", "label_source"]:
            new_ones[c] = new_ones[c].fillna("").astype(str)
        new_ones["weight_manual"] = (pd.to_numeric(new_ones["weight_manual"], errors="coerce")
                                       .fillna(0.0).astype("float64"))
        new_ones = new_ones[["original_name", "brand_manual", "chip_type_manual",
                             "package_manual", "flavor_manual", "weight_manual", "label_source"]]

        cnt_new = len(new_ones)
        if cnt_new > 0:
            client.insert_df(CLICKHOUSE_TABLE, new_ones)
            print(f"✅ Добавлено {cnt_new:,} новых товаров в справочник!")
        else:
            print("⊘ Новых товаров нет")

        print("\nПримеры новых товаров (первые 10):")
        for _, row in new_ones.head(10).iterrows():
            print(f"  • {row['original_name'][:80]} | {row['label_source']}")
    else:
        print("✅ Новых товаров нет — справочник актуален")

    total_after = client.query_df(
        f"SELECT COUNT(*) AS cnt FROM {CLICKHOUSE_TABLE}"
    )
    print(f"\n📊 Итоговая статистика:")
    print(f"  • Всего товаров в справочнике: {total_after['cnt'].iloc[0]:,}")
    print(f"  • Добавлено сегодня: {cnt_new:,}")

    client.close()
    print("✓ Соединение с ClickHouse закрыто")

except Exception:
    print("❌ Ошибка при работе с ClickHouse")
    traceback.print_exc()
    spark.stop()
    raise

# ============================================================
# ФИНАЛ
# ============================================================
print("\n" + "=" * 80)
print(f"✅ ОБНОВЛЕНИЕ СПРАВОЧНИКА ЗАВЕРШЕНО")
print(f"   Время: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
print("=" * 80)

spark.stop()