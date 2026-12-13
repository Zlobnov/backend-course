# Backend-разработка

## ДЗ1. Модерация объявлений

Python 3.12 или новее.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
fastapi dev
```

Документация API: http://127.0.0.1:8000/docs.

`POST /predict` принимает JSON с полями `seller_id`, `is_verified_seller`,
`item_id`, `name`, `description`, `category`, `images_qty`.
Все поля обязательны; типы проверяются строго, без преобразования строк в числа
или логические значения. Количество изображений не может быть отрицательным.

Ответ — одно JSON-значение: `true`, если в объявлении есть нарушение,
и `false`, если его нет. Нарушение есть только у неподтверждённого продавца
без изображений. Подтверждённый продавец проходит проверку независимо
от количества изображений.

```bash
curl -X POST http://127.0.0.1:8000/predict \
  -H 'Content-Type: application/json' \
  -d '{"seller_id":1,"is_verified_seller":false,"item_id":10,"name":"Велосипед","description":"Городской велосипед","category":2,"images_qty":0}'
```

Для этого запроса ответ — `true`.

Статусы: `200` — успешная проверка, `400` — неверные типы, отсутствующие поля
или некорректный JSON, `500` — ошибка при обработке объявления.
`GET /` возвращает `{"message":"Hello World"}`.

Обработчик находится в `routers/predict.py`, правило модерации — в
`services/moderation.py`, хранение полученных объявлений — в
`repositories/advertisements.py`. Репозиторий хранит последнюю версию объявления
по `item_id` в памяти процесса; после перезапуска данные исчезают.

Проверка:

```bash
pytest -v tests/test_predict.py
```

Тесты покрывают все сочетания подтверждения продавца и наличия изображений,
обязательность и типы полей, отрицательное количество изображений,
ошибки JSON, бизнес-логики и репозитория.

## ДЗ2. Asyncio и потоки

В `hw2` находятся три основные задачи и оба бонуса:

- последовательный и конкурентный запрос цен, таймауты и ограничение запросов семафором;
- неблокирующая отправка уведомлений;
- потокобезопасный LRU-кеш;
- мини-планировщик с ожиданием результатов задач и обнаружением deadlock.

Условия и тесты взяты из [репозитория курса](https://github.com/dalegorov-study/auth/tree/b018e93d14e58a3021cc097aacdca7dab31958f5/homework).
Внутри `hw2` изменены только четыре файла с заготовками решений.

```bash
pip install -r hw2/requirements.txt
(cd hw2/01_async_prices && pytest -v)
(cd hw2/02_find_blocking && pytest -v)
(cd hw2/03_thread_safe_lru && pytest -v)
(cd hw2/04_mini_event_loop && pytest -v)
```

Тесты запускаются отдельно из каждой папки, как указано в условиях.

## ДЗ3. PostgreSQL и предсказание по объявлению

`POST /simple_predict?item_id=…` принимает идентификатор объявления в строке
запроса. Сервис одним `JOIN` получает из PostgreSQL объявление и статус
продавца, затем применяет то же правило модерации, что и `/predict`.
Ответ — JSON-значение `true` или `false`. Для отсутствующего объявления
сервис возвращает `404`, для пропущенного или некорректного идентификатора — `400`.

### Запуск

Из корня репозитория, в активированном виртуальном окружении:

```bash
pip install -r requirements-dev.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
pytest -q
fastapi dev
```

Для сборки зависимости `psycopg2` утилите `pgmigrate` могут понадобиться
C-компилятор и `pg_config` из пакета разработки PostgreSQL (`libpq-dev`
в Debian/Ubuntu, `libpq` в Homebrew). Каталог с `pg_config` должен быть в `PATH`.
По умолчанию приложение и миграция используют базу `hw` на `localhost:5435`.

### Пример

Создайте продавца и объявление в запущенной БД. Последняя команда SQL вернёт
идентификатор, который нужно подставить в запрос.

```bash
docker compose exec -T postgres psql -U postgres -d hw <<'SQL'
WITH seller AS (
    INSERT INTO users (first_name, last_name, is_verified, violations_qty)
    VALUES ('Анна', 'Иванова', false, 0)
    RETURNING id
)
INSERT INTO advertisements (seller_id, name, description, category, images_qty)
SELECT id, 'Велосипед', 'Городской велосипед', 2, 0 FROM seller
RETURNING id;
SQL
```

Если база вернула `1`, запрос ниже вернёт `true` — у продавца без
подтверждения в объявлении нет изображений.

```bash
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=1'
```

## Фоновая модерация

Из корня проекта в активированном окружении выполните:

```bash
pip install -r requirements-dev.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

Запустите три процесса в отдельных терминалах с тем же окружением:

```bash
fastapi dev main.py
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Для объявления из примера выше отправьте `POST /async_predict`:

```bash
curl -X POST http://127.0.0.1:8000/async_predict \
  -H 'Content-Type: application/json' -d '{"item_id":1}'
```

Ответ содержит `task_id` и статус `pending`. Подставьте этот идентификатор в
`GET /moderation_result/{task_id}`. При статусе `completed` в поле
`is_violation` появится результат. При `failed` причина будет в `error_message`.
Если Kafka временно недоступна, событие остаётся в PostgreSQL. Relay отправит
его после восстановления связи. Если relay успел отправить событие и упал до
фиксации транзакции, воркер распознает повтор по `event_id`.

Аудит синхронных ответов пишется в `logs/predictions.jsonl`. После ответа
задача записи живёт в памяти FastAPI и при перезапуске может потеряться.
Поэтому для фоновой модерации задача и событие outbox сохраняются в одной транзакции.

### Партиции

Для трёх обработчиков запустите ещё две копии `python -m jobs.moderation_worker`.
Все они входят в группу `moderation-worker`. В [Redpanda Console](http://localhost:8080)
откройте Consumer Groups и выберите эту группу.

![Распределение трёх партиций moderation.requests по участникам группы](docs/consumer-group.jpg)

Ключ Kafka — строковый `item_id`. При неизменном числе партиций события одного
объявления попадают в одну партицию. Relay публикует их по порядку. Внутри
группы каждую партицию читает только один воркер. Он заканчивает обработку
или отправляет событие в DLQ до перехода к следующему смещению.

### Cron

Монитор раз в пять минут записывает размеры очередей и возраст старейших задач
в `logs/moderation_monitor.log`. Поле `alert` становится истинным, когда задача
ждёт больше десяти минут. Второй экземпляр пропускает запуск, если первый
ещё держит блокировку. Ночная очистка удаляет отправленные события старше
суток и отметки об обработке старше недели под advisory lock PostgreSQL.

Перед установкой строк из `jobs/crontab.example` замените `/opt/backend-course`
на полный путь к своему проекту и создайте каталог логов командой `mkdir -p logs`.
