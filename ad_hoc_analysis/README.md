# Карты

Запускайте скрипты из `ad_hoc_analysis`. Восстановите входные файлы в `data/`,
например `perekrestok_tt.xlsx` для интерактивной карты «Перекрёсток».
Генератор общей карты `generate_map.py` использует `CLICKHOUSE_HOST`,
`CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` и `YANDEX_GEOCODER_KEYS`
(список ключей через запятую).

Для просмотра сгенерированных карт задайте `KAFTAL_MAP_USERS` как JSON-объект
с именами пользователей и паролями и запустите Flask:

```bash
python -m flask --app app run --host 127.0.0.1 --port 5050
```
