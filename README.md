# architect-bionicpro

## Задание 1

[Схема](./BionicPRO_C4_model.drawio)

На схеме контейнеры, добавленные к изначальной схеме и относящиеся к аутентификации и авторизации, обозначены красным.

Для аутентификации протезов используется mTLS, не OAuth - этого нет в проекте, только на схеме.

Также на схеме есть API Gateway, который валидирует запросы, проверяя сессии с помощью auth backend - в проекте API gateway отсутствует, сервисы (`bionicpro-reports`) сами заботятся о проверке.

Сервис `bionicpro-auth` реализует OAuth flow, а также предоставляет ручку для ротации сессий, `bionicpro-reports` её использует.

Сессия ротируется только на загрузке отчёта (не на главной).

У всех кук secure=false, тк нет https (не настраивал сертификаты и тп).

Сессии хранятся в памяти.

Помимо шифрования токенов для защиты от timing атак используется constant time сравнение.

Для мэтчинга запроса login и callback используется отдельная кука.

keycloak стартует медленно, надо немного подождать иначе он не будет обслуживать запросы.

```realm-export.json``` - комбинация экспортированных и установленных вручную настроек, он полностью самодостаточен - после импорта ничего не надо делать руками.

Для keycloak используетс image ```playaru/keycloak-russian:26.5.0.1``` - там встроена интеграция с Yandex IDP.

БД `bionicpro-auth-db` используется только для хранения профилей, запрошенных из Yandex.

Проверить, что записи создаются можно так:

```
docker exec -it bionicpro-auth-db /bin/bash

psql -h 127.0.0.1 -p 5432 -U postgres

select * from user_profiles;
```

## Задание 2

[Схема](./BionicPRO_C4_model.drawio)

На схеме контейнеры, добавленные к изначальной схеме и относящиеся к ETL, обозначены зелёным.

MinIO и CDC на схеме нет, тк это не было условием задачи.

К сожалению я не заметил в изначальном репозитории ветку , в которой уже есть crm-db и clickhouse.

Также я не заметил букв 'e.g' в надписи 'Oracle Database 12' на контейнере crm-db на схеме.

Поэтому развернул свою crm-db на Oracle XE.

Но условиям задания решение должно удовлетворять.

Данные телеметрии хранятся в data-db.

Для упрощения конфигурирования использовался Airflow Standalone.

Пароль пользователя admin можно взять из логов:

```
docker logs airflow-standalone 2>/dev/null | fgrep 'Login with username'
```

Отчёт может получить только пользователь с ролью ```prothetic_user``` (тут опечатка, но я не стал её исправлять).

У ручек ```bionicpro-reports``` есть параметр ```realtime``` - он говорит откуда брать данные - из таблицы, наполняемой aitrflow или таблицы, наполняемой Debezium.

Ручка ```days``` получает дни, за которые есть отчёты.

Посмотреть результаты работы Airflow можно так:

```
docker exec -it olap-clickhouse /bin/bash

clickhouse-client

use olap

select * from mart_patient_telemetry_daily
```

## Задание 3

Посмотреть, есть ли отчёты в MinIO, можно:

```
acli alias set local http://localhost:9002 minio_user minio_password

acli ls --recursive local/reports/
```

Для этого надо поставить MinIO cli:

```
wget https://dl.min.io/aistor/mc/release/linux-amd64/acli_20260919152459.0.0_amd64.deb
dpkg -i acli_20260919152459.0.0_amd64.deb
acli --version
```

Бэкенд ```bionicpro-reports``` подписывает ссылки, есть ручка для проверки подписи - её вызывает nginx.

## Задание 4

Для интеграции Oracle с Debezium используется технология LogMiner: https://debezium.io/documentation/reference/stable/connectors/oracle.html

Создание коннекторов производится однократным запуском контейнера ```bionicpro-debezium-register```.

Посмотреть результаты работы Debezium можно так:

```
docker exec -it olap-clickhouse /bin/bash

clickhouse-client

use olap

select * from mart_patient_telemetry_realtime
```
