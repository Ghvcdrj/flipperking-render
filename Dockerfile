FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PORT=10000 BOT_ENABLED=0 TZ=Asia/Dushanbe
WORKDIR /app
COPY flipper_king_testnet_maker.py flipper_king_hedge_ea.py cloud_runner.py ./
RUN mkdir -p /app/logs && useradd -m -u 10001 bot && chown -R bot /app
USER bot
EXPOSE 10000
# Торговля включается только переменной BOT_ENABLED=1 в настройках хостинга.
CMD ["python", "-u", "cloud_runner.py"]
