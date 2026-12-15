# Потоковая обработка вакансий: Kafka и Iceberg

Вариант 4: «Программист, разработчик на C# и .NET». Бровкин Аким Алексеевич, группа J3310, ИСУ 465282.

Продолжение ДЗ № 6 ([hh-lakehouse](https://github.com/seichikk/hh-lakehouse)). 150 самых свежих вакансий варианта из слоя silver по одной уходят в Kafka. Сервис модели определяет по каждой грейд и формат работы, а приёмник дописывает ответы в таблицу Iceberg `stream.vacancy_answers`. Таблица зарегистрирована в каталоге `lake`, в том же, где лежат bronze, silver и gold из ДЗ № 6.

В сданном прогоне ответы даёт сервис на регулярных выражениях с паузой 1–2 секунды на вакансию. Отчёт лежит в [REPORT.md](REPORT.md), ответы, выгруженные из Iceberg, — в [answers.csv](answers.csv).

## Как устроено

```
producer.py ──► vacancies ──► decision_service.py ──► answers ──► sink.py ──► lake.stream.vacancy_answers
 отправитель     топик 1       сервис модели           топик 2     приёмник     таблица Iceberg
```

| компонент | файл | что делает |
|---|---|---|
| отправитель | [pipeline/producer.py](pipeline/producer.py) | читает 150 вакансий из `data/batch.jsonl` и по одной пишет их в топик `vacancies` с интервалом 0,5 с |
| сервис модели | [pipeline/decision_service.py](pipeline/decision_service.py) | читает `vacancies` в группе `decision-service`, задаёт два вопроса и пишет ответ в `answers`; ответ и offset фиксирует одной транзакцией Kafka |
| правила и модель | [pipeline/decision.py](pipeline/decision.py) | сервис на регулярных выражениях и клиент decision model с нарезкой длинного текста на части |
| приёмник | [pipeline/sink.py](pipeline/sink.py) | читает `answers` в группе `iceberg-sink` и дописывает ответы в Iceberg пачками до 10 штук или раз в 10 с |

Kafka 4.4.0 работает в одном контейнере Docker в режиме KRaft. В топиках по одной партиции, `retention.ms=-1`, поэтому прочитанные сообщения не удаляются.

## Что где лежит

| путь | что внутри |
|---|---|
| [schemas/](schemas) | JSON Schema сообщений обоих топиков; отправитель и сервис модели проверяют по ним каждое сообщение перед отправкой, получатели — при чтении |
| [pipeline/prepare.py](pipeline/prepare.py) | этап 1: выборка 150 вакансий из silver в [data/batch.jsonl](data/batch.jsonl) |
| [pipeline/run_stream.py](pipeline/run_stream.py) | прогон целиком: сервисы, отправитель, `kill -9` сервиса модели на 75-й вакансии, пауза 2 минуты, перезапуск, снимки `kafka-consumer-groups.sh` |
| [pipeline/monitor.py](pipeline/monitor.py) | раз в 10 с вызывает `kafka-consumer-groups.sh --describe --all-groups` и считает строки в Iceberg |
| [pipeline/check.py](pipeline/check.py) | проверка потерь и повторов, сверка с топиками, выгрузка `answers.csv`, метрики |
| [pipeline/long_test.py](pipeline/long_test.py), [data/long_labels.json](data/long_labels.json) | проверка decision model на 20 самых длинных вакансиях и эталонный формат работы для них с цитатами из описаний |
| [logs/](logs) | журналы: `prepare.log` и папка `regex/` с журналами сданного прогона |
| [results/regex/](results/regex) | `metrics.json` со скоростью и лагом, `check.json` с итогами проверки |
| [answers.csv](answers.csv) | таблица ответов из Iceberg, колонки те же, что у сообщения в топике `answers` |
| [docker-compose.yml](docker-compose.yml), [scripts/kafka.sh](scripts/kafka.sh) | Kafka в Docker и создание топиков |
| [scripts/setup.sh](scripts/setup.sh), [scripts/run.sh](scripts/run.sh) | установка окружения и прогон целиком |

В `logs/regex/` журнал каждого сервиса лежит отдельно: `producer.log`, `decision_run1.log` и `decision_run2.log` (до и после остановки), `sink.log`, `monitor.log`. Кроме них там `run.log` с ходом прогона, `consumer_groups.log` с сырым выводом `kafka-consumer-groups.sh`, `lag.csv` с его разбором, снимки `groups_*.txt` после остановки, перед перезапуском, после него и в конце, `events.json` и `check.log`.

## Как запустить

Нужны Docker, Python 3.12 и папка с ДЗ № 6: каталог `lake` берётся из `~/lakehouse/warehouse/catalog.db`, другой путь задаёт переменная `LAKEHOUSE_DIR`.

```bash
scripts/setup.sh
scripts/run.sh regex
```

`run.sh` поднимает Kafka и создаёт топики, собирает выборку и запускает поток с тестом на остановку. Затем `check.py` проверяет таблицу и выгружает `answers.csv`. По шагам то же самое:

```bash
scripts/kafka.sh
.venv/bin/python -m pipeline.prepare
.venv/bin/python -m pipeline.run_stream --name regex --backend regex --reset
.venv/bin/python -m pipeline.check --name regex
```

`--reset` удаляет и заново создаёт топики, удаляет группы потребителей и таблицу `stream.vacancy_answers` вместе с её файлами, поэтому каждый прогон начинается с пустого состояния.

## Вариант с decision model

Под decision model подготовлен второй бэкенд: T-Decision-1-2B от Т-Банка в квантовании Q4_K_M, `llama-server` из llama.cpp b12701 и официальный адаптер модели с API `/v1/systemone`. Модель запускается отдельно от сервиса:

```bash
scripts/setup.sh model
scripts/run.sh model
```

`setup.sh model` скачивает llama.cpp и файлы модели и сверяет их sha256. `run.sh model` поднимает `llama-server` с адаптером через `scripts/model.sh`, проверяет модель на 20 самых длинных вакансиях и запускает поток с `--backend model`. В сданном прогоне этот бэкенд не запускался.
