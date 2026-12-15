# Product Ranking & Search Pipeline (FastAPI + Meilisearch)

ETL, многостратегийный скоринг каталога и REST API поиска/витрин на базе **Python**, **Pandas**, **Meilisearch** и **FastAPI**.

Пайплайн агрегирует сырые выгрузки каталога и пользовательские события (просмотры, корзина, покупки), выполняет entity resolution с уровня варианта (SKU/штрих-код) на уровень `product_id`, рассчитывает ранжирующий скор с учётом временного затухания и публикует отдельные индексы под каждую стратегию в Meilisearch.

---

## Архитектура

```mermaid
flowchart LR
  subgraph Input ["Сырые выгрузки"]
    CAT["Catalog CSV (варианты / SKU)"]
    EVT["Events JSON (views, cart, purchases)"]
  end

  subgraph ETL ["ETL & Feature Engine"]
    LDR["RawDataLoader & EventStreamBuilder"]
    CLN["EntityResolver & PipelineCleaner"]
    ENG["FeatureEngine (4 стратегии скоринга)"]
    IDX["SearchIndexer"]
  end

  subgraph Serving ["Поиск и API"]
    MS[("Meilisearch\n(index per strategy)")]
    API["FastAPI (api_service)"]
  end

  CAT --> LDR --> CLN --> ENG
  EVT --> LDR --> ENG
  ENG --> IDX --> MS --> API
```

### Ключевые инженерные решения
- **Zero Future Leakage:** расчёт признаков строго ограничен `as_of_date` и окном дат (`PIPELINE_SCORE_WINDOW_DAYS` / `START` / `END`), события после даты среза отсекаются до агрегации.
- **Entity Resolution (Variant -> Product):** события уровня варианта связываются по штрих-коду с `product_id` до агрегации дневных метрик, чтобы не терять статистику между разными размерами одной модели.
- **4 стратегии скоринга в отдельных индексах:**
  - `baseline` — классический баланс просмотров и покупок с exponential half-life decay;
  - `funnel` — логарифмированные просмотры + чистые добавления в корзину + покупки;
  - `robust` — учёт уникальных пользователей (`unique_viewers`, `unique_cart_customers`, `unique_buyers`) для устойчивости к накруткам;
  - `commercial` — упор на заказы, штуки и логарифм выручки.
- **Безопасные фильтры Meilisearch:** экранирование пользовательских строк в `_escape_filter_value`, нормализация стратегий (`normalize_strategy`) и fallback через `MEILISEARCH_INDEX_OVERRIDE`.

---

## Быстрый старт (Docker Compose + Демо-каталог)

```bash
cp .env.example .env
docker compose up -d --build

# Загрузить синтетический каталог (20 товаров, 4 стратегии скоринга) в Meilisearch
python src/seed_demo.py
```

После запуска:
- **FastAPI Swagger UI:** `http://localhost:8000/docs`
- **Healthcheck:** `GET http://localhost:8000/health`
- **Meilisearch:** `http://localhost:7700`

### Локальный запуск API и пайплайна

```bash
pip install -r requirements.txt
docker compose up -d meilisearch
python src/seed_demo.py

# Запуск FastAPI
uvicorn api_service:app --app-dir src --host 0.0.0.0 --port 8000

# Или генерация CSV без запущенного Meilisearch:
python src/seed_demo.py --dry-run
```

---

## Тесты (`pytest`)

Юнит- и API-тесты покрывают очистку каталога, резолвинг стратегий/индексов, формулы скоринга (`half-life`, `novelty`, бусты, защиту от утечки будущих событий) и эндпоинты FastAPI (с мок-клиентом Meilisearch):

```bash
pip install pytest httpx
pytest -q
```

---

## Основные эндпоинты API

| Метод | Путь | Назначение |
|-------|------|------------|
| `GET` | `/health` | Проверка связности с Meilisearch и статуса сервиса |
| `GET` | `/products/trending?limit=20&strategy=baseline` | Топ товаров по `final_score` |
| `GET` | `/products/new?limit=20` | Новинки (`is_new = true`) |
| `GET` | `/products/sale?limit=20` | Товары со скидкой (`is_sale = true`) |
| `GET` | `/products/page/{page_tag}` | Готовые подборки витрины (`new_arrivals`, `sale`, `men`, `jackets`) |
| `POST` | `/products/search` | Полнотекстовый поиск с фильтрами (`brand`, `category`, `gender`, `price`) и выбором стратегии |

---

## Структура репозитория

```text
product-ranking-meilisearch/
├── pipeline/
│   ├── config.py                     # Конфигурация путей и параметров пайплайна
│   ├── orchestrator.py               # Оркестрация этапов Loader -> Cleaner -> Scorer -> Indexer
│   ├── cleaner/                      # EntityResolver и нормализация каталога
│   ├── loader/                       # Потоковый парсинг каталога и событий
│   ├── feature_engine/               # Расчёт популярности, новизны, бустов и 4 стратегий
│   └── search_indexer/               # Подготовка документов и настройка ранжирования в Meilisearch
├── src/
│   ├── api_service.py                # FastAPI-сервис витрины и поиска
│   ├── run_pipeline.py               # CLI запуска полного пайплайна
│   ├── check_pipeline.py             # Диагностический прогон пайплайна
│   └── index_all_strategy_indexes.py # Публикация всех стратегий в отдельные индексы
├── tests/                            # Pytest-тесты (cleaner, feature engine, FastAPI API)
├── docs/                             # Детальная документация формул и архитектуры
├── docker-compose.yml
└── Dockerfile.api
```
