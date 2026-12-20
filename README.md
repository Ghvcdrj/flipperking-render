# FlipperKing — пакет для бесплатного облачного хостинга

Состав:
- `flipper_king_testnet_maker.py` — копия бота с бокса (только стандартная библиотека Python).
- `cloud_runner.py` — обёртка: HTTP `/health`, `/status`, `/logs` на `$PORT` + сторож бота (перезапуск при падении или heartbeat > 60 с).
- `Dockerfile`, `Procfile`, `runtime.txt`, `requirements.txt` (пусто: внешних пакетов нет), `render.yaml`.

Режимы:
- `BOT_ENABLED=0` (по умолчанию) — только health-сервер и проверка доступности Binance (`/status` → поле `binance`: demo-fapi, testnet, live fapi). Торговля не запускается.
- `BOT_ENABLED=1` — запускается торговый бот. Нужны переменные `BINANCE_TESTNET_API_KEY` и `BINANCE_TESTNET_API_SECRET`.

## Порядок переноса (важно: две копии на одном аккаунте запускать нельзя)
1. Создать на GitHub приватный репозиторий и загрузить содержимое этой папки (без `.env*` и `logs/`).
2. На хостинге создать Web Service из репозитория, регион Франкфурт (или Сингапур), план Free, `BOT_ENABLED=0`.
3. Открыть `https://<адрес>/status`: `demo_fapi` и `live_fapi` должны быть `http: 200`. Если `451` — регион заблокирован, выбрать другой.
4. Добавить ключи демо-счёта в переменные окружения хостинга (не в репозиторий).
5. На боксе остановить локальную копию: `/workspace/binance_flipper_king/stop_testnet.sh`, убедиться, что процессов бота и сторожа нет.
6. Скопировать `logs/flipperking_testnet_state.json`, `logs/daily_stats.json`, `logs/daily_stats.csv`, `logs/baskets_testnet.csv` (по желанию, для сохранения статистики). Без файла состояния бот при старте берёт позицию с биржи.
7. Поставить `BOT_ENABLED=1` на хостинге и перезапустить сервис. Проверить `/status` и `/logs`.
8. Для хостингов, которые засыпают (Render — 15 мин без запросов, Koyeb free — 1 час), добавить внешний пинг `/health` каждые 10 минут (cron-job.org или UptimeRobot, бесплатно).

Локальная проверка без торговли:
```
PORT=18091 BOT_ENABLED=0 python3 -u cloud_runner.py
curl http://127.0.0.1:18091/health
```
