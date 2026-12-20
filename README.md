# FlipperKing — пакет для бесплатного облачного хостинга

Состав:
- `flipper_king_hedge_ea.py` — копия FLIPPER KING EA с видео: Hedge Mode, две независимые пачки LONG и SHORT, сетка вверх (LONG) и вниз (SHORT), фиксированный лот, закрытие стороны целиком при Net >= basket-tp, мягкая защита депозита (только стандартная библиотека Python).
- `flipper_king_testnet_maker.py` — прежний односторонний мейкер-бот с бокса.
- `cloud_runner.py` — обёртка: HTTP `/health`, `/status`, `/logs` на `$PORT` + сторож бота (перезапуск при падении или heartbeat > 60 с).
- `Dockerfile`, `Procfile`, `runtime.txt`, `requirements.txt` (пусто: внешних пакетов нет), `render.yaml`.

Режимы:
- `BOT_ENABLED=0` (по умолчанию) — только health-сервер и проверка доступности Binance (`/status` → поле `binance`: demo-fapi, testnet, live fapi). Торговля не запускается.
- `BOT_ENABLED=1` — запускается торговый бот.

Выбор бота: `BOT_SCRIPT=flipper_king_hedge_ea.py` (по умолчанию) или `BOT_SCRIPT=flipper_king_testnet_maker.py`.

Параметры Hedge EA (переменные окружения, если `BOT_ARGS` не задан):
| Переменная | По умолчанию | Смысл |
|---|---|---|
| `FK_ENTRY_MODE` | `maker` | `maker` = Post-Only GTX при достижении уровня; `stop` = биржевые STOP_MARKET как в видео |
| `FK_GRID_STEP` | `15` | шаг сетки, $ |
| `FK_BASKET_TP` | `0.15` | закрыть сторону целиком при чистом Net >= $, с учётом комиссий |
| `FK_LOT` | `0.01` | лот, BTC |
| `FK_MAX_POS_PER_SIDE` | `0` | 0 = авто от депозита и плеча (для $100 и 20x: 2 на сторону) |
| `FK_MAX_DRAWDOWN` | `-25` | мягкая защита депозита, $; `0` = выкл. |
| `FK_EXIT_MODE` | `maker` | чем закрывать пачку: `maker` (GTX) или `market` |

Hedge EA требует Hedge Mode (`dualSidePosition=true`). Если на счёте есть открытые позиции или ордера, биржа откажет (-4068/-4067): бот пишет понятную ошибку и завершается с кодом 4, сторож его не перезапускает. Код 7 = сработала защита депозита, тоже без перезапуска.

Для торговли нужны переменные `BINANCE_TESTNET_API_KEY` и `BINANCE_TESTNET_API_SECRET`.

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
