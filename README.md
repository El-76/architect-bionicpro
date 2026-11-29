# architect-bionicpro

## Задача 1

Для аутентификации протезов используется mTLS, не OAuth - этого нет в проекте, только на схеме.

Также на схеме есть API Gateway, который валидирует запросы, проверяя сессии с помощью auth backend - в проекте API gateway отсутствует, сервисы (`bionicpro-reports`) сами заботятся о проверке.

Сервис `bionicpro-auth` реализует OAuth flow, а также предоставляет ручку для ротации сессий, `bionicpro-reports` её использует.

Сессия ротируется только на загрузке отчёта (не на главной).

У всех кук secure=false, тк нет https (не нестраивал сертификаты и тп).

Сессии хранятся в памяти.

Помимо шифрования токенов для защиты от timing атак используется constant time сравнение.

Для мэтчинга запроса login и callback используется отдельная кука.

keycloak стартует медленно, надо немного подождать иначе он не будет обслуживать запросы к нему.

realm-export.json - комбинация экспортированных и установленных влучную настроек, он полностью самодостаточен - после импорта ничего не надо делать руками.

Для keycloak используетс image playaru/keycloak-russian:26.5.0.1 - там встроена интеграция с Yandex IDP.

БД `bionicpro-auth-db` используется только для хранения профилей, запрошенных из Yandex.



## Architecture

- `bionicpro-auth` owns the browser session and is the only service that talks to Keycloak.
- The frontend starts login through `bionicpro-auth` and keeps only the HTTP-only `session_id` cookie.
- `bionicpro-reports` validates and rotates the session through the private auth endpoint, checks the Keycloak access token and `prosthetic_user` role, and queries ClickHouse.
- Generated CSV files are stored in the private MinIO/S3 bucket. `reports-cdn` is an Nginx reverse proxy with disk caching and signed-URL validation.
- Airflow remains the existing batch ETL path: it reads CRM data from Oracle XE and sensor telemetry from PostgreSQL, then populates the batch ClickHouse mart.
- The CDC path is additional, not a replacement: Debezium captures Oracle CRM and PostgreSQL telemetry changes, Kafka transports the events, ClickHouse KafkaEngine consumes them, and a refreshable MaterializedView builds the realtime reporting mart.

The CDC setup and the one-time preparation steps for existing database volumes are documented in [CDC.md](CDC.md).

## Configuration

1. Copy `bionicpro-auth/.env.example` to `bionicpro-auth/.env`.
2. Set `OIDC_CLIENT_SECRET` to the current secret of the `bionicpro-auth` client in Keycloak (Clients → bionicpro-auth → Credentials).
3. Set `TOKEN_ENCRYPTION_KEY` to a long random secret. The application derives a 256-bit AES key from this value and uses AES-GCM to encrypt refresh tokens before storing them in RAM.
4. Set `AUTH_INTERNAL_SECRET` to a different long random secret. Configure the exact same value in `bionicpro-reports` as its `AUTH_INTERNAL_SECRET`.
5. Do not commit `.env` or share either secret.

Both secrets must be at least 32 bytes. For example, generate independent values with:

```bash
openssl rand -hex 32
openssl rand -hex 32
```

Then start the services included in this repository:

```bash
docker compose up --build
```



## OLAP storage (ClickHouse)

The OLAP database is ClickHouse (`olap-clickhouse`), not PostgreSQL. The Airflow DAG writes the star-schema dimensions, append-only telemetry facts, and the denormalized `olap.mart_patient_telemetry_daily` reporting table to ClickHouse.

- HTTP interface from the host: `http://localhost:8123`
- Native protocol from the host: `localhost:9000`
- Database: `olap`
- User/password for this local development compose: `olap` / `olap_dev`
- Inside Docker, use host `olap-clickhouse` and HTTP port `8123`.

The ClickHouse data is persisted in the `clickhouse_data` Docker volume. The base schema is initialized from `clickhouse/init.sql`; the CDC tables and views are initialized from `clickhouse/cdc.sql` on the first initialization of an empty data volume. The previous PostgreSQL `olap_data` volume is not migrated automatically; it is left untouched. The existing Airflow DAG continues to repopulate the batch mart from Oracle and telemetry PostgreSQL. The Airflow image installs `clickhouse-connect` and connects using `CLICKHOUSE_*` environment variables.

ClickHouse does not provide PostgreSQL-style foreign keys, unique constraints, or multi-table transactions. The fact table is append-only and uses `measurement_id` as the incremental watermark; dimensions use `ReplacingMergeTree`; the daily reporting mart is rebuilt by the DAG. `bionicpro-reports` reads the batch mart by default and switches to `olap.mart_patient_telemetry_realtime` when `realtime=1` is supplied.

## bionicpro-reports integration contract

For every protected endpoint, before executing its business logic:

1. Read the incoming `session_id` cookie from the browser request.
2. Call `POST http://<bionicpro-auth-host>:8081/internal/session/validate-and-rotate`.
3. Forward the cookie unchanged in the `Cookie` header.
4. Add `X-Internal-Auth: <AUTH_INTERNAL_SECRET>`.
5. If `bionicpro-auth` responds with `401`, return `401` to the browser and forward any `Set-Cookie` header (it clears the expired cookie). If it responds with `403`, the internal secret is misconfigured; do not treat that as an anonymous user. For upstream `5xx`, return an appropriate `5xx`.
6. On `200`, parse JSON fields `user_id`, `username`, `access_token`, and `access_token_expires_at`.
7. Copy the `Set-Cookie` response header from `bionicpro-auth` to the response sent to the browser. This is how the browser receives the rotated session ID. Do not expose the raw session ID in JSON.
8. Use `access_token` only inside `bionicpro-reports` (for example, pass it to the existing authorization/business layer or downstream service). Never send it to the browser.

Example internal request:

```http
POST /internal/session/validate-and-rotate HTTP/1.1
Host: bionicpro-auth:8081
Cookie: session_id=<browser-cookie-value>
X-Internal-Auth: <shared-secret>
```

Example successful internal response:

```http
HTTP/1.1 200 OK
Set-Cookie: session_id=<new-random-id>; Path=/; Max-Age=1800; HttpOnly; SameSite=Lax
Content-Type: application/json

{
  "user_id": "<keycloak-sub>",
  "username": "user1",
  "access_token": "<access-token>",
  "access_token_expires_at": "2026-11-15T20:00:00Z"
}
```

The internal endpoint is protected by `X-Internal-Auth` and must only be reachable by trusted backend services. In a deployment with a Docker network, use the service DNS name `bionicpro-auth:8081` and keep the port off the public network if possible. The current compose file publishes port 8081 for the local frontend login flow.

Because frontend and bionicpro-reports use different ports on the same host, the browser sends the host-scoped cookie to both when `credentials: 'include'` is used. `bionicpro-reports` must enable credentialed CORS for exactly `http://192.168.56.106:3000` (not `*`) and expose `Content-Disposition` if the frontend reads it.

## Session and token behavior

- Access token lifetime in the supplied realm export: 120 seconds.
- Session idle timeout: 30 minutes.
- Session absolute lifetime: 8 hours.
- Refresh tokens are rotated by Keycloak (`Revoke Refresh Token` enabled, maximum reuse 0).
- Refresh tokens are AES-256-GCM encrypted in memory; access tokens are kept in memory.
- A protected request through `bionicpro-reports` rotates the session ID. The old ID is removed from the active session map. A short 5-second alias lets already-in-flight parallel requests using the old cookie receive the same new cookie rather than spuriously failing; after that grace period the old ID is rejected.
- `/auth/session` only checks the session for the frontend page and does not rotate it.
- Sessions and token material are in RAM and are lost on `bionicpro-auth` restart.

## Keycloak realm import caveat

Keycloak's `--import-realm` does not overwrite a realm that already exists in its database. If `reports-realm` already exists, update these settings manually in Realm Settings:

- Tokens → Access Token Lifespan: `2 minutes`.
- Sessions → SSO Session Idle: `30 minutes`.
- Sessions → SSO Session Max: `8 hours`.
- Tokens → Revoke Refresh Token: enabled; Refresh Token Max Reuse: `0`.

The realm export no longer embeds the `bionicpro-auth` client secret. For an existing realm, the current client secret remains in Keycloak; for a newly imported realm, retrieve the generated secret from the Keycloak client credentials page and put it in `.env`.

## Cookie flags

For the requested local HTTP test setup, cookie flags are intentionally unchanged: `Secure=false`, `HttpOnly=true`, `SameSite=Lax`. Do not use this configuration over an untrusted network or in production; production must use HTTPS and `Secure=true`.



echo -n "eyJhbGciOiJSUzI1NiIsInR5cCIgOiAiSldUIiwia2lkIiA6ICJnVTU1NHFnX0JkaEpyMDNabC13ZV82ZTIzdlg1ejFUdkZhQ24zTDNIbGZNIn0.eyJleHAiOjE3OTUwMzQ4MTEsImlhdCI6MTc5NTAzNDY5MSwiYXV0aF90aW1lIjoxNzk1MDM0NjkxLCJqdGkiOiI1Y2I4ZTZhNy0wOTM2LTRjNDAtOWFiMy01ZmE1MWQ3NDNkZDUiLCJpc3MiOiJodHRwOi8vMTkyLjE2OC41Ni4xMDY6ODA4MC9yZWFsbXMvcmVwb3J0cy1yZWFsbSIsImF1ZCI6ImFjY291bnQiLCJzdWIiOiJhOTI1ZTc4MS0zZmJlLTQ3MWUtYjBmZC00NjliNzRmZjMwYWIiLCJ0eXAiOiJCZWFyZXIiLCJhenAiOiJiaW9uaWNwcm8tYXV0aCIsIm5vbmNlIjoiSm9sREZESXZfOXhSUmVtZTFxQjhwcS1FdEVKN1NsZWNreDVBUExmYjBZcyIsInNlc3Npb25fc3RhdGUiOiJjMjIyNzZmYy1mZmQyLTQxMDktYTNlMC1lYWUzNTRjMzgwNjMiLCJhY3IiOiIxIiwicmVhbG1fYWNjZXNzIjp7InJvbGVzIjpbInByb3RoZXRpY191c2VyIiwib2ZmbGluZV9hY2Nlc3MiLCJkZWZhdWx0LXJvbGVzLXJlcG9ydHMtcmVhbG0iLCJ1bWFfYXV0aG9yaXphdGlvbiJdfSwicmVzb3VyY2VfYWNjZXNzIjp7ImFjY291bnQiOnsicm9sZXMiOlsibWFuYWdlLWFjY291bnQiLCJtYW5hZ2UtYWNjb3VudC1saW5rcyIsInZpZXctcHJvZmlsZSJdfX0sInNjb3BlIjoib3BlbmlkIHByb2ZpbGUgZW1haWwiLCJzaWQiOiJjMjIyNzZmYy1mZmQyLTQxMDktYTNlMC1lYWUzNTRjMzgwNjMiLCJlbWFpbF92ZXJpZmllZCI6ZmFsc2UsInByZWZlcnJlZF91c2VybmFtZSI6ImpvaG4uZG9lIiwiZW1haWwiOiJqb2huQGV4YW1wbGUuY29tIn0.HNpEpFxihYBEvp4rGtSuEhAs9DRPFh6Os1nLtatsNocpBe880MxNqcYgI-n5GFAFmWxGs9606jhbZJTyGajkpwGUEaJ_2pi9deUCiRAZL2Ipq06qNrlhv6lOWK-Z2lpvMmle1WYNJp274lifasq_B-4OFE3O9pzML5kzlFDHzfx7_aR1hCFxlxqhFmCiBvkqbyG6baVBYnTFWlJnZwGKlEEfihuBOJxKRTdLQg4CUGkRiR-HGd_UUH0jpv3rVpH6WQN8nDNXhAyaDJl8ZTl3PmCAXMeedr1GbYptRzQXRUsxRaJBMHcASieJGQ6TtcCs9o44nVQ-2XYZh_jnoqvjTA" | cut -d '.' -f2 | tr '_-' '/+' | base64 -d 2>/dev/null | jq .
{
  "exp": 1795034811,
  "iat": 1795034691,
  "auth_time": 1795034691,
  "jti": "5cb8e6a7-0936-4c40-9ab3-5fa51d743dd5",
  "iss": "http://192.168.56.106:8080/realms/reports-realm",
  "aud": "account",
  "sub": "a925e781-3fbe-471e-b0fd-469b74ff30ab",
  "typ": "Bearer",
  "azp": "bionicpro-auth",
  "nonce": "JolDFDIv_9xRReme1qB8pq-EtEJ7Sleckx5APLfb0Ys",
  "session_state": "c22276fc-ffd2-4109-a3e0-eae354c38063",
  "acr": "1",
  "realm_access": {
    "roles": [
      "prothetic_user",
      "offline_access",
      "default-roles-reports-realm",
      "uma_authorization"
    ]
  },
  "resource_access": {
    "account": {
      "roles": [
        "manage-account",
        "manage-account-links",
        "view-profile"
      ]
    }
  },
  "scope": "openid profile email",
  "sid": "c22276fc-ffd2-4109-a3e0-eae354c38063",
  "email_verified": false,
  "preferred_username": "john.doe",
  "email": "john@example.com"
}



1. Browser Flow

Authentication → Flows → Browser → Conditional 2FA => REQUIRED

Authentication → Flows → Browser → Conditional 2FA -> OTP Foem => REWUIRED

2. Новые пользователи

   Authentication → Required Actions → Configure OTP.

       Enabled => On
       Set as default action => On



1. Identiry Providers

Yandex

  Client ID
  Client Secret
  Store tokens => On


http://192.168.56.106:8080/realms/reports-realm/broker/yandex/endpoint


Настройка для bionicpro-auth
1. Открой Clients → bionicpro-auth.
2. Перейди в Client scopes.
3. Открой bionicpro-auth-dedicated.
4. Перейди в Mappers → Configure a new mapper.
5. Выбери User Session Note.
Заполни настройки:
Mapper: Identity Provider
NameIdentity Provider


User Session Noteidentity_provider

Token Claim Nameidentity_provider

Claim JSON TypeString


Add to access token
ON

Add to ID token
По желанию



Realm Roles

default-roles-reports-realm

Assign role -> broker/read token



docker exec -it bionicpro-auth-db /bin/bash

/ # psql -h 127.0.0.1 -p 5432 -U postgres
psql (16.16)
Type "help" for help.

postgres=# \d+
                                         List of relations
 Schema |     Name      | Type  |  Owner   | Persistence | Access method |    Size    | Description
--------+---------------+-------+----------+-------------+---------------+------------+-------------
 public | user_profiles | table | postgres | permanent   | heap          | 8192 bytes |
(1 row)

postgres=# select * from user_profiles;
 keycloak_user_id | username | identity_provider | email | display_name | first_name | last_name | yandex_user_id | profile_data | created                   _at | updated_at
------------------+----------+-------------------+-------+--------------+------------+-----------+----------------+--------------+--------                   ----+------------
(0 rows)

postgres=# select * from user_profiles;
           keycloak_user_id           |  username   | identity_provider |         email         |  display_name   | first_name | last_name                    | yandex_user_id |                                                                                                                                                               profile_data                                                                                                                                                               |          created_at           |          updated_at
--------------------------------------+-------------+-------------------+-----------------------+-----------------+------------+----------                   -+----------------+-----------------------------------------------------------------------------------------------------------------------                   ------------------------------------------------------------------------------------------------------------------------------------------                   -----------------------------------+-------------------------------+-------------------------------
 642caea6-ec83-4c0b-b2f4-8d06bfe53e07 | yndx.maaaah | yandex            | yndx.maaaah@yandex.ru | Anton Ostroumov | Anton      | Ostroumov                    | 389218555      | {"id": "389218555", "login": "yndx.maaaah", "psuid": "1.ABQgPA.rTYlyMioFqgIMZ8Ea93_Sw.9bhARG1s3eVIFI1hv0DVBQ", "emails                   ": ["yndx.maaaah@yandex.ru"], "birthday": "1979-08-17", "client_id": "2fc66db9b68f498a819f8d184b65de8b", "default_email": "yndx.maaaah@yan                   dex.ru", "is_avatar_empty": false} | 2026-11-21 20:10:44.842737+00 | 2026-11-21 20:10:44.842737+00
(1 row)




















II этап


maaaah@debian:~/architect-bionicpro$ docker exec -it data-postgres /bin/bash
root@4058ef4907c6:/# psql -h 127.0.0.1 -p 5432 -U data_user -d data_db
psql (16.16 (Debian 16.16-1.pgdg13+1))
Type "help" for help.

data_db=# \d+
                                                        List of relations
 Schema |                  Name                  |   Type   |   Owner   | Persistence | Access method |    Size    | Description
--------+----------------------------------------+----------+-----------+-------------+---------------+------------+-------------
 public | sensor_measurements                    | table    | data_user | permanent   | heap          | 328 kB     |
 public | sensor_measurements_measurement_id_seq | sequence | data_user | permanent   |               | 8192 bytes |
(2 rows)

data_db=# select * from sensor_measurements;




maaaah@debian:~/architect-bionicpro$ docker exec -it crm-oracle /bin/bash
bash-4.4$ sqlplus CRM/crm@//localhost:1521/XEPDB1

SQL*Plus: Release 21.0.0.0.0 - Production on Sun Nov 22 10:50:03 2026
Version 21.3.0.0.0

Copyright (c) 1982, 2021, Oracle.  All rights reserved.

Last Successful login time: Sun Nov 22 2026 10:49:19 +00:00

Connected to:
Oracle Database 21c Express Edition Release 21.0.0.0.0 - Production
Version 21.3.0.0.0

SQL> select FIRST_NAME, LAST_NAME from PATIENTS;

FIRST_NAME
--------------------------------------------------------------------------------
LAST_NAME
--------------------------------------------------------------------------------
John
Doe

Alex
Johnson

Prothetic
One


FIRST_NAME
--------------------------------------------------------------------------------
LAST_NAME
--------------------------------------------------------------------------------
Prothetic
Two

Prothetic
Three


docker logs airflow-standalone | fgrep 'Login with username'




wget https://dl.min.io/aistor/mc/release/linux-amd64/acli_20260919152459.0.0_amd64.deb
dpkg -i acli_20260919152459.0.0_amd64.deb
acli --version


acli alias set local http://localhost:9002 minio_user minio_password

acli ls --recursive local/reports/


docker compose restart reports-cdn
