# Test System (FastAPI + Scheduler + Postgres + MongoDB + MinIO)

Сервис запускается через один `docker-compose` и делает фоновую генерацию тестовых данных.

Что происходит каждые `SCHEDULER_INTERVAL_SEC` секунд (по умолчанию 2):

1. Генерируется случайный payload.
2. В Postgres создаётся запись в таблице `events`.
3. В MinIO загружается JSON-файл события (`events/<event_id>.json`).
4. Эти же данные дублируются в MongoDB (`events_mirror`).

## Запуск

```bash
docker compose up --build
```

## Проверка

- API: `http://localhost:8000`
- Health: `http://localhost:8000/health`
- Последние события: `http://localhost:8000/events/latest?limit=10`

`Postgres`, `MongoDB` и `MinIO` работают внутри docker-сети (`compose`) и не публикуют порты на хост.

## Переменные окружения

См. `.env.example` (используется `.env`).
