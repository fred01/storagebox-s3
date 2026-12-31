# storagebox-s3

S3-совместимый сервис поверх [Hetzner Storage Box](https://www.hetzner.com/storage/storage-box/) — дешёвое хранилище артефактов сборки. Протокол S3 берётся из [`s3s`](https://github.com/Nugine/s3s), до Storage Box сервис ходит по SFTP.

```
S3-клиент ──HTTP/SigV4──▶ storagebox-s3 ──SFTP──▶ Storage Box
```

## Запуск

1. В панели Hetzner включите у Storage Box **SSH support** (порт 23).
2. Создайте `.env` по образцу и заполните:

   ```sh
   cp .env.example .env && chmod 600 .env
   openssl rand -hex 24   # S3_SECRET_KEY
   ssh-keyscan -p 23 -t ed25519 uXXXXXX.your-storagebox.de | ssh-keygen -lf -   # SFTP_HOST_FINGERPRINT
   ```

3. `docker compose up -d --build`

Сервис слушает `127.0.0.1:8014`. Для доступа снаружи поставьте перед ним reverse proxy с TLS: прокси должен передавать `Host` без изменений (он входит в подпись) и не ограничивать размер тела запроса.

```sh
export AWS_ACCESS_KEY_ID=factory AWS_SECRET_ACCESS_KEY=... AWS_DEFAULT_REGION=us-east-1
aws --endpoint-url http://127.0.0.1:8014 s3 mb s3://artifacts
aws --endpoint-url http://127.0.0.1:8014 s3 cp build.tar.gz s3://artifacts/app/build.tar.gz
```

Клиенту нужен **path-style** адрес (`endpoint/bucket/key`); virtual-hosted-style не поддерживается.

Готовый образ CI публикует после каждого изменения в `main`: `ghcr.io/fred01/storagebox-s3:<номер прогона>`.

## Что поддерживается

- Бакеты: list, create, head, delete, location.
- Объекты: put, get (включая `Range`), head, delete, delete-objects, copy.
- ListObjects v1 и v2: prefix, delimiter, пагинация, `encoding-type=url`.
- Multipart upload, включая upload-part-copy.
- SigV4 с одной парой ключей, presigned URL. Анонимного доступа нет.
- `Content-MD5` и `x-amz-checksum-*` (CRC32, CRC32C, CRC64NVME, SHA1, SHA256).
- `If-Match` / `If-None-Match`.

Нет версионирования, ACL, политик, lifecycle, шифрования на стороне сервера. Теги не сохраняются (запрос тегов объекта возвращает пустой список).

## Ограничения

- **Один экземпляр** сервиса на один каталог `SFTP_ROOT`: согласованность записи обеспечивается блокировкой в памяти. В Kubernetes нужны `replicas: 1` и `strategy: {type: Recreate}` — при `RollingUpdate` два экземпляра какое-то время работают одновременно.
- Если связь оборвётся во время перезаписи, у объекта могут пропасть метаданные: он читается, но без `Content-Type`, пользовательских заголовков и контрольных сумм, а ETag оканчивается на `-ext`. Повторите запись.
- **Сборка multipart гоняет данные через сервис** (читает части и пишет объект заново): SFTP не умеет склеивать файлы на сервере. Держите сервис поближе к Storage Box — например, в том же регионе Hetzner. На время сборки нужно место под вторую копию объекта.
- Отрезок ключа между `/` — не длиннее 255 байт после кодирования (каталоги — 253).
- Листинг обходит каталоги по SFTP и читает ETag каждого объекта отдельно: на больших плоских каталогах он медленный.
- Storage Box — это RAID на одном сервере, а не реплицированное облачное хранилище. Незаменимое храните ещё где-то.

## Как лежат данные

```
<SFTP_ROOT>/buckets/<bucket>/...   содержимое объектов
<SFTP_ROOT>/meta/<bucket>/...      ETag и заголовки (JSON)
<SFTP_ROOT>/uploads/               незавершённые multipart-загрузки (удаляются через 7 дней)
<SFTP_ROOT>/tmp/                   недописанные файлы (удаляются через сутки)
```

Файлы объектов лежат как есть и читаются обычным SFTP-клиентом. К именам каталогов добавляется `~d` (ключи `a` и `a/b` должны уживаться), `~` в именах записывается как `~7E`.

## Разработка

```sh
scripts/cargo.sh build          # cargo в контейнере, Rust на хосте не нужен
scripts/integration-test.sh     # все тесты против OpenSSH SFTP в контейнере
```

## Альтернатива

Если нужен только доступ по S3 и не нужен свой код, то же самое умеет `rclone serve s3` поверх SFTP-remote.
