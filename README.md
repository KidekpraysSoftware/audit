# KidekAudit Spring Integration

Библиотека доставки аудита для Java 21 и Spring Boot 3.5. Входная очередь и опрос реализованы через `QueueChannel` и `PollingConsumer` в контексте приложения Spring Boot.

| Модуль и пакет                          | Назначение                                                    |
|-----------------------------------------|---------------------------------------------------------------|
| `audit-spring-boot-starter` · `service` | Публичный `AuditService`, пакетная резервная запись и вычитка |
| `dto`                                   | `AuditEvent`, `AuditMessage`, `AuditStats` и данные вычитки   |
| `enums`                                 | Режимы резервной записи и состояния доставки                  |
| `mapper`                                | Преобразование `AuditEvent` в `AuditMessage` через MapStruct  |
| `config`                                | Автоконфигурация и настройки Spring Boot                      |
| `ingress`                               | Ограниченный буфер Spring Integration                         |
| `kafka`                                 | Отправка в Main и Reserve                                     |
| `persistence`                           | Spring Data JPA, сущность аудита и MapStruct                  |
| `audit-demo`                            | Демоприложение с `CreateConsentEvent` и HTTP-заглушкой        |

## Запуск

```powershell
docker compose up -d --wait postgres kafka-main kafka-reserve
mvn package
java -jar audit-demo/target/audit-demo-0.21.0-SNAPSHOT.jar
```

```powershell
curl.exe -i -X POST http://127.0.0.1:18080/consents/00000000-0000-0000-0000-000000000001
```

HTTP `202` возвращается после Kafka ACK или коммита PostgreSQL. `Audit-Event-Id` содержит UUID. Для повтора с тем же UUID передайте его в заголовке `Idempotency-Key`. PostgreSQL доступен на порту `35432`, Main Kafka на `39093`, Reserve Kafka на `49093`, собственная Kafka на `59093`.

Для запуска демо с резервной записью в Kafka поднимите три брокера и выберите режим при старте приложения.

```powershell
docker compose up -d --wait kafka-main kafka-reserve kafka-backup
mvn package
java -jar audit-demo/target/audit-demo-0.21.0-SNAPSHOT.jar --audit.backup-mode=kafka
```

Для четырёх Docker-реплик сначала запустите одну с обновлением схемы. Следующий запуск проверяет уже созданную схему.

```powershell
$env:SPRING_JPA_HIBERNATE_DDL_AUTO = 'update'
docker compose --profile containers up -d --wait --build --scale audit=1 audit
$env:SPRING_JPA_HIBERNATE_DDL_AUTO = 'validate'
docker compose --profile containers up -d --wait --scale audit=4 audit
docker compose port --index 1 audit 18080
```

## Подключение к микросервису

Установите артефакт в локальный Maven-репозиторий командой `mvn install` и подключите `org.kidekdev:audit-spring-boot-starter:0.21.0-SNAPSHOT`. Для режима `db` микросервис подключает `spring-boot-starter-data-jpa` и драйвер PostgreSQL. Подключение задаётся через `spring.datasource`, настройки Hibernate через `spring.jpa`. Стартер использует Spring Data-репозиторий `AuditEventJpaRepository` и `PlatformTransactionManager` микросервиса.

Добавьте `org.kidekdev.springaudit.persistence` в существующее сканирование сущностей и репозиториев. Для микросервиса со стандартной JPA-конфигурацией аннотации выглядят так.

```java
@EntityScan(basePackageClasses = {MyApplication.class, AuditEventEntity.class})
@EnableJpaRepositories(basePackageClasses = {MyApplication.class, AuditEventJpaRepository.class})
class MyApplication {
}
```

При нескольких единицах персистентности зарегистрируйте сущность и репозиторий аудита в одной единице и сделайте её `JpaTransactionManager` основным через `@Primary`. Таблицей `audit_event` управляет микросервис. Настройки `audit.database-schema`, `audit.schema-action` и `audit.jdbc-batch-size` перенесите в `spring.jpa.properties.hibernate.default_schema`, `spring.jpa.hibernate.ddl-auto` и `spring.jpa.properties.hibernate.jdbc.batch_size` соответственно.

```yaml
audit:
  enabled: true
  backup-mode: db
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
```

`@ConditionOnAuditEnabled` регистрирует бины аудита при `audit.enabled=true`. `audit.backup-mode` выбирает реализацию резервной записи и вычитки. По умолчанию действует `db`. Для каждого подключённого Kafka-кластера укажите адреса и топик в `application.yaml`. Для `kafka` добавьте настройки собственной Kafka с группой consumer. [Конфигурация демоприложения](audit-demo/src/main/resources/application.yaml)

```yaml
audit:
  backup-mode: kafka
  backup-kafka:
    bootstrap-servers:
      - backup-kafka:9092
    template:
      default-topic: audit-backup
    consumer:
      group-id: audit-backup
  backup-kafka-pause: 10s
```

Режим `kafka` работает с тремя брокерами и допускает запуск без JPA-зависимостей.

Для плановой смены режима сначала вычитайте текущую очередь, затем остановите поды старого режима и запустите их с новым значением. События, оставшиеся в прежнем хранилище, продолжат обрабатываться при следующем запуске соответствующего режима.

Внедрите `org.kidekdev.springaudit.service.AuditService` и передайте неизменяемое событие, унаследованное от `org.kidekdev.springaudit.dto.AuditEvent`. Каждый тип события реализует `toParams()` и возвращает свои поля в `Map<String, String>`. Если дополнительных полей нет, верните `Map.of()`.

```java
CompletionStage<Void> receipt = auditService.audit(event);
```

При приёме MapStruct создаёт `AuditMessage` из общих полей `id`, `occurredAt`, `type` и результата `toParams()`. В очередь попадает JSON этого сообщения. Вызов возвращает подтверждение, которое завершается асинхронно. При переполнении буфера или закрытом приёме stage завершается исключением. Не ждите `receipt` на рабочем потоке микросервиса, если ответ не зависит от подтверждения аудита. При неизвестном результате повторите исходное событие с прежним UUID.

`ObjectMapper` из контекста микросервиса преобразует `AuditMessage` в `JsonNode`. Сообщение передаётся в `KafkaTemplate<String, JsonNode>` с UUID в качестве ключа и без заголовков. Для Main и Reserve стартер регистрирует отдельные бины `mainKafkaTemplate` и `reserveKafkaTemplate`. В демо `consentId` находится в `params`. При резервной записи JSON сохраняется как строка `audit_event.body`, а при вычитке снова преобразуется в `JsonNode`.

## Обновление с версии 0.3

Приостановите приём событий, дождитесь вычитки резервной очереди старой версией и остановите её экземпляры. Затем примените миграцию в схеме таблицы `audit_event` и запустите новую версию. Если в очереди остались старые записи, миграция завершится ошибкой и PostgreSQL откатит изменения схемы. [Миграция 0.4.0](db/upgrade-0.4.0.sql)

## Доставка и настройки

- Диспетчер опрашивает входную очередь раз в секунду и обрабатывает до 64 записей за опрос. Интервал задаётся через `audit.ingress-poll-interval`.
- Main получает событие первым. При ошибке отправки сервис пробует Reserve с тем же UUID. Если попытка в Reserve не удалась или слоты отправки Main насыщены, диспетчер передаёт событие в резервное хранилище выбранного режима.
- При 300 событиях во входной очереди диспетчер передаёт накопившийся снимок фоновому потоку записи. По умолчанию экземпляр принимает до 1 024 неподтверждённых событий, а писатель сохраняет пачки до 128 событий. Настройки доступны как `audit.ingress-flush-threshold`, `audit.capacity` и `audit.batch-size`. Порог 0 отключает сброс по длине очереди.
- `audit.main-kafka`, `audit.reserve-kafka` и `audit.backup-kafka` используют формат `KafkaProperties` Spring Boot. В каждом кластере `max.block.ms` и `delivery.timeout.ms` по умолчанию равны 1000 и 8000 миллисекундам. Настраивайте их через `producer.properties`. Параметры подключения и безопасности задаются в `bootstrap-servers`, `security`, `ssl` и `properties`. [Свойства Kafka в Spring Boot](https://docs.spring.io/spring-boot/3.5/appendix/application-properties/)
- Вычитка БД использует `SKIP LOCKED`. Транзакция фиксирует аренду до отправки события. После Kafka ACK отдельная транзакция удаляет запись при совпадении токена аренды.
- Consumer собственной Kafka фиксирует offset после ACK от Main или Reserve. Если обе недоступны, consumer приостанавливает вычитку на `audit.backup-kafka-pause` с сохранением членства в группе, затем повторяет доставку. Если резервная запись нового события в собственную Kafka тоже не удалась, приложение пишет ошибку в лог и завершает подтверждение исключением. `AuditStats` отдельно учитывает успешные и неуспешные резервные записи в Kafka.
- При штатной остановке `@PreDestroy` пытается записать неподтверждённые события в выбранное хранилище. Бюджет на остановку аудита настраивается через `audit.shutdown-timeout` и по умолчанию равен 30 секундам. Заложите его после ожидания остановки HTTP в общий бюджет завершения пода.
- При принудительном завершении процесса возможна потеря событий из памяти. После неизвестного результата Kafka, падения между ACK и удалением из БД или падения до фиксации offset возможна повторная доставка с тем же UUID.

## Проверки

```powershell
mvn test
docker compose up -d --wait postgres kafka-main kafka-reserve kafka-backup
mvn -Pdocker-it verify
```

Тесты проверяют переключение на Reserve, устойчивое подтверждение, сброс 300 событий и `@PreDestroy`. Docker-профиль временно останавливает брокеры и PostgreSQL из локального Compose. Он проверяет паузу Kafka-вычитки, сохранение offset при рестарте, доставку через Reserve, отказ всех трёх брокеров и конкурентную вычитку PostgreSQL.
