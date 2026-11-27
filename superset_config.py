# Оформление обычного Superset для Кафталя, ориентир: Superset 4.0.2.
import os
from flask_appbuilder.security.manager import AUTH_DB

# Существующие параметры подключения и авторизации сохранены.
SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = 'sqlite:////app/superset_home/superset.db'
AUTH_TYPE = AUTH_DB
SUPERSET_WEBSERVER_PORT = 8088
ENABLE_PROXY_FIX = True
BABEL_DEFAULT_LOCALE = 'ru'
LANGUAGES = {
    'ru': {'flag': 'ru', 'name': 'Русский'},
    'en': {'flag': 'us', 'name': 'English'},
}
# Сохранено из исходника. В штатной 4.0.2 этот параметр не является
# механизмом перевода React-интерфейса; для него используются locale-каталоги.
CUSTOM_TRANSLATIONS = {'ru': {'Dashboard': 'Дашборд', 'Charts': 'Графики', 'Datasets': 'Датасеты', 'SQL Lab': 'SQL Лаборатория', 'Data': 'Данные', 'Settings': 'Настройки', 'Save': 'Сохранить', 'Cancel': 'Отмена', 'Delete': 'Удалить', 'Edit': 'Редактировать', 'Create': 'Создать', 'Filter': 'Фильтр', 'Search': 'Поиск', 'Export': 'Экспорт', 'Import': 'Импорт', 'Run': 'Запустить', 'Stop': 'Остановить', 'Refresh': 'Обновить', 'Download': 'Скачать', 'Upload': 'Загрузить', 'Add': 'Добавить', 'Remove': 'Удалить', 'Name': 'Название', 'Description': 'Описание', 'Owner': 'Владелец', 'Created': 'Создано', 'Modified': 'Изменено', 'Actions': 'Действия', 'No data': 'Нет данных', 'Loading...': 'Загрузка...', 'Error': 'Ошибка', 'Success': 'Успешно', 'Warning': 'Предупреждение', 'Info': 'Информация', 'Confirm': 'Подтвердить', 'Close': 'Закрыть', 'Back': 'Назад', 'Next': 'Далее', 'Finish': 'Завершить', 'Copy': 'Копировать', 'Paste': 'Вставить', 'Undo': 'Отменить', 'Redo': 'Повторить', 'Zoom in': 'Приблизить', 'Zoom out': 'Отдалить', 'Full screen': 'Полный экран', 'Share': 'Поделиться', 'Embed': 'Встроить', 'API': 'API', 'Documentation': 'Документация', 'Community': 'Сообщество', 'Profile': 'Профиль', 'Logout': 'Выйти', 'Login': 'Войти', 'Register': 'Регистрация', 'Password': 'Пароль', 'Username': 'Имя пользователя', 'Email': 'Электронная почта'}}

APP_NAME = 'Кафталь | Аналитика продаж'
THEME_OVERRIDES = {
    'borderRadius': 8,
    'colors': {
        'primary': {
            'base': '#2458A6', 'dark1': '#1D4785', 'dark2': '#163663',
            'light1': '#7295CA', 'light2': '#A1B9DD', 'light3': '#D0DCEE',
            'light4': '#E8EEF7', 'light5': '#F3F6FB',
        },
        'secondary': {
            'base': '#B86E0B', 'dark1': '#935809', 'dark2': '#6E4207',
            'dark3': '#492C04', 'light1': '#D4A15F', 'light2': '#E3C096',
            'light3': '#F1DFC9', 'light4': '#F8EFE4', 'light5': '#FCF8F2',
        },
        'grayscale': {
            'base': '#586779', 'dark1': '#26354A', 'dark2': '#15243A',
            'light1': '#8C99A8', 'light2': '#D7DFE8', 'light3': '#EAF0F5',
            'light4': '#F4F6FA', 'light5': '#FFFFFF',
        },
        'text': {'label': '#586779', 'help': '#66768A'},
    },
    'typography': {
        'families': {'sansSerif': '"Segoe UI", Arial, sans-serif'},
    },
}

EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    {
        'id': 'kaftal_classic', 'label': 'Кафталь — Основная',
        'description': 'Контрастная палитра для брендов, вкусов и сетей.',
        'isDefault': True,
        'colors': ['#2458A6', '#C27A14', '#12857E', '#7856A6',
                   '#C55360', '#507F9E', '#7A8640', '#9C6955',
                   '#637185', '#936D91'],
    },
    {
        'id': 'kaftal_cool', 'label': 'Кафталь — Морская',
        'description': 'Сине-бирюзовая палитра для небольшого числа категорий.',
        'isDefault': False,
        'colors': ['#173D71', '#2458A6', '#337FBA', '#12857E', '#51A69C', '#82BFC0'],
    },
]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [
    {
        'id': 'kaftal_heat', 'label': 'Кафталь — Интенсивность',
        'description': 'Светлое → тёмное: рост показателя.',
        'isDefault': True, 'isDiverging': False,
        'colors': ['#EFF4FB', '#D4E0F2', '#A5BFDF', '#7297CA', '#4674B4', '#2458A6', '#173D71'],
    },
]

# Append this fragment to ordinary superset_config.py (not the client config).
EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    scheme for scheme in globals().get('EXTRA_CATEGORICAL_COLOR_SCHEMES', [])
    if scheme.get('id') != 'kaftal_orange'
] + [{
    'id': 'kaftal_orange',
    'label': 'Кафталь · Orange',
    'description': 'Orange accents with contrasting colors for analytical series',
    'colors': ['#F47721', '#243746', '#F5B041', '#3C8D83', '#BE531C', '#8099AC', '#E8C078', '#705A80'],
}]

# Append this fragment to the Superset instance's superset_config.py.
# Kaftal Russian dashboard locale
D3_FORMAT = {
    **globals().get('D3_FORMAT', {}),
    'decimal': ',',
    'thousands': '\u00a0',
    'grouping': [3],
    'currency': ['', '\u00a0₽'],
}

EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    scheme for scheme in globals().get('EXTRA_CATEGORICAL_COLOR_SCHEMES', [])
    if scheme.get('id') != 'kaftal_orange'
] + [{
    'id': 'kaftal_orange',
    'label': 'Кафталь · Orange',
    'description': 'Orange accents with contrasting colors for analytical series',
    'colors': ['#F47721', '#243746', '#F5B041', '#3C8D83', '#BE531C', '#8099AC', '#E8C078', '#705A80'],
}]


# BEGIN Kaftal Superset appearance
# Installed in the main Superset instance's config by deploy_kaftal_superset.sh.
# Kaftal Russian dashboard locale
D3_FORMAT = {
    **globals().get('D3_FORMAT', {}),
    'decimal': ',',
    'thousands': '\u00a0',
    'grouping': [3],
    'currency': ['', '\u00a0₽'],
}

EXTRA_CATEGORICAL_COLOR_SCHEMES = [
    scheme for scheme in globals().get('EXTRA_CATEGORICAL_COLOR_SCHEMES', [])
    if scheme.get('id') != 'kaftal_orange'
] + [{
    'id': 'kaftal_orange',
    'label': 'Кафталь · Orange',
    'description': 'Orange accents with contrasting colors for analytical series',
    'colors': ['#F47721', '#243746', '#F5B041', '#3C8D83', '#BE531C', '#8099AC', '#E8C078', '#705A80'],
}]

_previous_theme = globals().get('THEME_OVERRIDES', {})
_previous_colors = _previous_theme.get('colors', {})
THEME_OVERRIDES = {
    **_previous_theme,
    'borderRadius': 8,
    'colors': {
        **_previous_colors,
        'primary': {
            **_previous_colors.get('primary', {}),
            'base': '#B74713',
            'dark1': '#8C3410',
            'dark2': '#61230D',
            'light1': '#D26A32',
            'light2': '#EB9B68',
            'light3': '#F6C9AB',
            'light4': '#FBE7DA',
            'light5': '#FFF4EA',
        },
    },
}

_KAFTAL_CATALOG_CSS = '''
.dashboard-list-view {
  --kaftal-accent: #b74713;
  --kaftal-line: #efd9c9;
  --kaftal-highlight: #fff3e7;
  background: #fbf8f5;
  border-radius: 12px;
}
.dashboard-list-view :is(.ant-card, .list-view-card, [data-test="list-view-card"]) {
  border: 1px solid var(--kaftal-line);
  border-top: 3px solid #e57e44;
  border-radius: 12px;
  box-shadow: 0 2px 8px #572b1010;
  transition: border-color .16s ease, box-shadow .16s ease;
}
.dashboard-list-view :is(.ant-card, .list-view-card, [data-test="list-view-card"]):is(:hover, :focus-within) {
  border-color: #cf6b35;
  box-shadow: 0 6px 20px #74370925;
}
.dashboard-list-view .ant-card .ant-card-cover {
  background: linear-gradient(120deg, #ffe3cb, #fff8f0);
}
.dashboard-list-view tbody tr:is(:hover, :focus-within) > td {
  background: var(--kaftal-highlight);
}
.dashboard-list-view tbody tr:has(a[href*="/superset/dashboard/kaftal-chips-overview-v1"]) > td {
  background: var(--kaftal-highlight);
}
.dashboard-list-view a[href*="/superset/dashboard/"] {
  color: var(--kaftal-accent);
  font-weight: 650;
}
.dashboard-list-view a[href*="/superset/dashboard/"]:focus-visible {
  outline: 2px solid var(--kaftal-accent);
  outline-offset: 3px;
}
@media (prefers-reduced-motion: reduce) {
  .dashboard-list-view :is(.ant-card, .list-view-card, [data-test="list-view-card"]) {transition: none;}
}
'''

_previous_app_mutator = globals().get('FLASK_APP_MUTATOR')


def FLASK_APP_MUTATOR(app):
    from flask import Response
    from jinja2 import ChoiceLoader, DictLoader, PrefixLoader

    if _previous_app_mutator:
        _previous_app_mutator(app)

    original_loader = app.jinja_loader
    app.jinja_loader = ChoiceLoader([
        DictLoader({
            'tail_js_custom_extra.html': (
                '{% include "kaftal-original/tail_js_custom_extra.html" ignore missing %}'
                '<link rel="stylesheet" href="{{ url_for(\'kaftal_catalog_css\') }}">'
            ),
        }),
        PrefixLoader({'kaftal-original': original_loader}),
        original_loader,
    ])

    @app.get('/_kaftal/theme.css')
    def kaftal_catalog_css():
        return Response(_KAFTAL_CATALOG_CSS, mimetype='text/css', headers={'Cache-Control': 'no-cache'})
# END Kaftal Superset appearance
