# TimeBook API Gateway

Самостоятельный сервис FastAPI. Использует HTTP/JSON, проверяет JWT RS256 локально публичным ключом Auth Service, распределяет запросы между экземплярами TimeBook по Round Robin. База данных Gateway не нужна.

## Запуск

Общий стенд запускается из корня проекта через Docker Compose, см. [README-Docker.md](../../README-Docker.md). Gateway получает публичный ключ Auth Service и адреса двух настоящих экземпляров TimeBook. Swagger доступен по http://127.0.0.1:8000/docs.

Для запуска вне Docker скопируйте `.env.example` в `.env`, укажите доступные адреса Auth Service и TimeBook, путь к публичному ключу и запустите `python main.py` из этой папки. Приватный ключ Gateway не нужен.

## Контракт

| Клиент → Gateway | Gateway → сервис | JWT |
|---|---|---|
| GET /health | локально | нет |
| POST /api/auth/register | Auth: POST /auth/register | нет |
| POST /api/auth/login | Auth: POST /auth/login | нет |
| GET /api/resources | TimeBook: GET /resources | да |
| GET /api/resources/{resource_id}/schedule | TimeBook: GET /resources/{resource_id}/schedule | да |
| POST /api/bookings | TimeBook: POST /booking | да |

Короткие маршруты `/auth/register`, `/auth/login`, `/resources`, `/booking` также поддерживаются Gateway (тот же формат клиентского тела). Старые маршруты тренеров и истории удалены. Для защищённых запросов: `Authorization: Bearer <JWT>`.

Регистрация и вход используют JSON `{"login":"demo","password":"TestPassword123"}`. Auth Service выпускает JWT, Gateway возвращает его и HTTP-код без изменения.

Каталог содержит ресурсы и признак частичного результата `partial`. По `resource_id` Gateway запрашивает расписание в TimeBook и передаёт ответ со слотами, их вместимостью и числом свободных мест.

Клиентское тело для создания: `{"resource_id":7,"slot_id":70,"request_id":"unique-request"}`. Gateway преобразует его в `{"res_id":7,"usr_id":3,"slot_id":70,"request_id":"unique-request"}` (3 — пример ID из проверенного JWT). Ответ TimeBook, например `{"booking_id":42,"status":"confirmed"}`, передаётся без изменения.

Для всех защищённых запросов Gateway самостоятельно добавляет `X-User-ID`. Не копируются пользовательские заголовки Authorization и X-User-ID; поля usr_id/user_id в клиентском JSON запрещены. TimeBook должен быть доступен только доверенным сервисам, иначе заголовок можно подделать при прямом обращении.

Идентификаторы ресурса, слота и бронирования — положительные целые до 2^63-1. `request_id` — непустая строка до 128 символов (клиент генерирует UUID). Gateway не изменяет её и не делает скрытых повторов POST. При ошибке подключения GET может быть направлен другому экземпляру TimeBook. При тайм-ауте POST возвращается 503 с неизвестным результатом; повторять следует исходный запрос с тем же request_id. Ответы TimeBook, в том числе 202 и Retry-After, сохраняются.

## Тесты

Из папки api_gateway:

```powershell
python -m pytest -v test_gateway.py
```

Тесты используют MockTransport и не требуют запущенных серверов. Консольный клиент `test.py` работает с настоящим HTTP Gateway, для повтора последней операции сохраняет её параметры в памяти текущей сессии. Для сквозного теста используйте `services/docker/scripts/check_local.py` из корня проекта.

## Ограничение частоты запросов

Gateway учитывает все входящие HTTP-запросы по IP клиента в фиксированных окнах по 60 секунд. Лимит задаётся через `RATE_LIMIT_PER_MINUTE` (по умолчанию 120). При превышении Gateway возвращает HTTP 429 с `Retry-After` в секундах. Счётчики локальны для каждого процесса Gateway.
