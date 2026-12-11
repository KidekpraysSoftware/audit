# KidekAudit Spring Integration

Библиотека доставки аудита для Java 21 и Spring Boot 3.5. Входная очередь и опрос реализованы через `QueueChannel` и `PollingConsumer` в контексте приложения Spring Boot.

| Модуль и пакет | Назначение |
| --- | --- |
| `audit-spring-boot-starter` · `api` | `AuditService`, `AuditEvent`, `AuditMessage` и счётчики |
| `config` | Автоконфигурация и настройки Spring Boot |
| `ingress` | Ограниченный буфер Spring Integration |
| `delivery` | Обработка, пакетная резервная запись и вычитка |
| `kafka` | Асинхронная отправка в Main и Reserve |
| `persistence` | Spring Data JPA, сущность аудита и MapStruct |
| `audit-demo` | Демоприложение с `CreateConsentEvent` и HTTP-заглушкой |

## Запуск

```powershell
docker compose up -d --wait postgres kafka-main kafka-reserve
mvn package
java -jar audit-demo/target/audit-demo-0.10.0-SNAPSHOT.jar
```

```powershell
curl.exe -i -X POST http://127.0.0.1:18080/consents/00000000-0000-0000-0000-000000000001
```

HTTP `202` возвращается после Kafka ACK или коммита PostgreSQL. `Audit-Event-Id` содержит UUID. Для повтора с тем же UUID передайте его в заголовке `Idempotency-Key`. PostgreSQL доступен на порту `35432`, Main Kafka на `39093`, Reserve Kafka на `49093`.

Для четырёх Docker-реплик сначала запустите одну с обновлением схемы. Следующий запуск проверяет уже созданную схему.

```powershell
$env:AUDIT_SCHEMA_ACTION = 'update'
docker compose --profile containers up -d --wait --build --scale audit=1 audit
$env:AUDIT_SCHEMA_ACTION = 'validate'
docker compose --profile containers up -d --wait --scale audit=4 audit
docker compose port --index 1 audit 18080
```

## Подключение к микросервису

Установите артефакт в локальный Maven-репозиторий командой `mvn install`. Подключите зависимость `org.kidekdev:audit-spring-boot-starter:0.10.0-SNAPSHOT` и драйвер PostgreSQL. Стартер использует `DataSource` приложения и создаёт отдельную единицу персистентности JPA для `AuditEventEntity`. Если в приложении несколько источников данных, Spring использует `@Primary`.

```yaml
audit:
  enabled: true
  main-kafka:
    bootstrap-servers:
      - main-kafka:9092
    template:
      default-topic: audit
  reserve-kafka:
    bootstrap-servers:
      - reserve-kafka:9092
    template:
      default-topic: audit
  database-schema: public
  schema-action: validate
```

Внедрите `org.kidekdev.springaudit.api.AuditService` и передайте неизменяемое событие, унаследованное от `AuditEvent`. В `toMessage(serviceName)` создайте `AuditMessage` с UUID исходного события. Специфичные поля события передайте через `params` типа `Map<String, String>`. Имя сервиса берётся из `spring.application.name`, по умолчанию используется `application`.

```java
CompletionStage<Void> receipt = auditService.audit(event);
```

Вызов помещает событие в память и возвращает подтверждение, которое завершается асинхронно. При переполнении буфера или закрытом приёме stage завершается исключением. Не ждите `receipt` на рабочем потоке микросервиса, если ответ не зависит от подтверждения аудита. При неизвестном результате повторите исходное событие с прежним UUID.

`AuditMessage` преобразуется в `JsonNode` и передаётся в `KafkaTemplate<String, JsonNode>` с UUID в качестве ключа и без заголовков. Для Main и Reserve стартер регистрирует отдельные бины `mainKafkaTemplate` и `reserveKafkaTemplate`. В демо `consentId` находится в `params`. При резервной записи JSON сохраняется как строка `audit_event.body`, а при вычитке снова преобразуется в `JsonNode`.

## Обновление с версии 0.3

Приостановите приём событий, дождитесь вычитки резервной очереди старой версией и остановите её экземпляры. Затем примените миграцию в схеме из `audit.database-schema` и запустите новую версию. Если в очереди остались старые записи, миграция завершится ошибкой и PostgreSQL откатит изменения схемы. [Миграция 0.4.0](db/upgrade-0.4.0.sql)

## Доставка и настройки

- Main получает событие первым. При ошибке отправки сервис пробует Reserve с тем же UUID. Если попытка в Reserve не удалась, событие сохраняется в PostgreSQL. При насыщении слотов отправки Main диспетчер сразу направляет событие в резервную запись.
- При 300 событиях во входной очереди диспетчер передаёт накопившийся снимок фоновому потоку записи. По умолчанию экземпляр принимает до 1 024 неподтверждённых событий, а писатель сохраняет пачки до 128 событий. Настройки доступны как `audit.ingress-flush-threshold`, `audit.capacity` и `audit.batch-size`. Порог 0 отключает сброс по длине очереди.
- `audit.main-kafka` и `audit.reserve-kafka` используют формат `KafkaProperties` Spring Boot. В каждом кластере `max.block.ms` и `delivery.timeout.ms` по умолчанию равны 1000 и 8000 миллисекундам. Настраивайте их через `producer.properties`. Параметры подключения и безопасности задаются в `bootstrap-servers`, `security`, `ssl` и `properties`. [Свойства Kafka в Spring Boot](https://docs.spring.io/spring-boot/3.5/appendix/application-properties/)
- Вычитка использует `SKIP LOCKED`. Транзакция фиксирует аренду до отправки события. После Kafka ACK отдельная транзакция удаляет запись при совпадении токена аренды. Вставка и удаление выполняются методами Spring Data JPA, обновления JPA сохраняет через управляемые сущности.
- При штатной остановке `@PreDestroy` пытается записать неподтверждённые события в PostgreSQL. Бюджет на остановку аудита настраивается через `audit.shutdown-timeout` и по умолчанию равен 30 секундам. Заложите его после ожидания остановки HTTP в общий бюджет завершения пода.
- При принудительном завершении процесса возможна потеря событий из памяти. После неизвестного результата Kafka или падения между ACK и удалением из БД возможна повторная доставка с тем же UUID.

## Проверки

```powershell
mvn test
docker compose up -d --wait postgres kafka-main kafka-reserve
mvn -Pdocker-it verify
```

Тесты проверяют переключение на Reserve, устойчивое подтверждение, сброс 300 событий и `@PreDestroy`. Docker-профиль временно останавливает Kafka из этого Compose, сверяет UUID при восстановлении и проверяет конкурентную вычитку PostgreSQL четырьмя воркерами, обработку истёкшей аренды и повтор пакетной записи при конфликте UUID.
