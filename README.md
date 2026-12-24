# KidekAudit Spring Integration

Библиотека доставки аудита для Java 21 и Spring Boot 3.5. Входная очередь и опрос реализованы через `QueueChannel` и `PollingConsumer` в контексте приложения Spring Boot.

| Модуль и пакет                          | Назначение                                                    |
|-----------------------------------------|---------------------------------------------------------------|
| `audit-spring-boot-starter` · `service` | Публичный `AuditService`, пакетная резервная запись и вычитка |
| `dto`                                   | `AuditEvent`, `AuditMessage`, `AuditStats`                      |
| `enums`                                 | Счётчики аудита и состояния доставки                          |
| `mapper`                                | Преобразование `AuditEvent` в `AuditMessage` через MapStruct  |
| `config`                                | Автоконфигурация и настройки Spring Boot                      |
| `ingress`                               | Ограниченный буфер Spring Integration                         |
| `kafka`                                 | Отправка в Main и Reserve                                     |
| `audit-demo`                            | Демоприложение с `CreateConsentEvent` и HTTP-заглушкой        |

## Запуск

```powershell
docker compose up -d --wait kafka-main kafka-reserve kafka-backup
mvn package
java -jar audit-demo/target/audit-demo-0.22.0-SNAPSHOT.jar
```

```powershell
curl.exe -i -X POST http://127.0.0.1:18080/consents/00000000-0000-0000-0000-000000000001
```

HTTP `202` возвращается после подтверждения от Kafka. `Audit-Event-Id` содержит UUID. Для повтора с тем же UUID передайте его в заголовке `Idempotency-Key`. Main Kafka доступна на порту `39093`, Reserve Kafka на `49093`, собственная Kafka на `59093`.

После сборки JAR можно запустить четыре реплики демо через Docker Compose.

```powershell
docker compose --profile containers up -d --wait --build --scale audit=4
docker compose port --index 1 audit 18080
```

## Подключение к микросервису

Установите артефакт в локальный Maven-репозиторий командой `mvn install` и подключите `org.kidekdev:audit-spring-boot-starter:0.22.0-SNAPSHOT`.

`@ConditionOnAuditEnabled` регистрирует бины аудита при `audit.enabled=true`. Укажите адреса и топики трёх Kafka-кластеров и группу чтения для собственной Kafka. [Конфигурация демоприложения](audit-demo/src/main/resources/application.yaml)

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
  backup-kafka:
    bootstrap-servers:
      - backup-kafka:9092
    template:
      default-topic: audit-backup
    consumer:
      group-id: audit-backup
  backup-kafka-pause: 10s
```

Внедрите `org.kidekdev.springaudit.service.AuditService` и передайте неизменяемое событие, унаследованное от `org.kidekdev.springaudit.dto.AuditEvent`. Каждый тип события реализует `toParams()` и возвращает свои поля в `Map<String, String>`. Если дополнительных полей нет, верните `Map.of()`.

```java
CompletionStage<Void> receipt = auditService.audit(event);
```

При приёме MapStruct создаёт `AuditMessage` из общих полей `id`, `occurredAt`, `type` и результата `toParams()`. В очередь попадает JSON этого сообщения. Вызов возвращает подтверждение, которое завершается асинхронно. При переполнении буфера или закрытом приёме stage завершается исключением. Не ждите `receipt` на рабочем потоке микросервиса, если ответ не зависит от подтверждения аудита. При неизвестном результате повторите исходное событие с прежним UUID.

`ObjectMapper` из контекста микросервиса преобразует `AuditMessage` в `JsonNode`. Сообщение передаётся в `KafkaTemplate<String, JsonNode>` с UUID в качестве ключа и без заголовков. Стартер регистрирует отдельные бины `mainKafkaTemplate`, `reserveKafkaTemplate` и `backupKafkaTemplate`. В демо `consentId` находится в `params`.

## Обновление до 0.22

Если предыдущая версия использует очередь в `audit_event`, приостановите приём и дождитесь её вычитки до обновления. Уберите `audit.backup-mode`, `audit.lease` и регистрации сущности и репозитория аудита из конфигурации микросервиса. Для резервной доставки заполните `audit.backup-kafka`.

## Доставка и настройки

- Диспетчер опрашивает входную очередь раз в секунду и обрабатывает до 64 записей за опрос. Интервал задаётся через `audit.ingress-poll-interval`.
- Main получает событие первым. При ошибке отправки сервис пробует Reserve с тем же UUID. Если попытка в Reserve не удалась или слоты отправки Main насыщены, диспетчер передаёт событие в собственную Kafka.
- При 300 событиях во входной очереди диспетчер передаёт накопившийся снимок фоновому потоку записи. По умолчанию экземпляр принимает до 1 024 неподтверждённых событий, а писатель сохраняет пачки до 128 событий. Настройки доступны как `audit.ingress-flush-threshold`, `audit.capacity` и `audit.batch-size`. Порог 0 отключает сброс по длине очереди.
- `audit.main-kafka`, `audit.reserve-kafka` и `audit.backup-kafka` используют формат `KafkaProperties` Spring Boot. В каждом кластере `max.block.ms` и `delivery.timeout.ms` по умолчанию равны 1000 и 8000 миллисекундам. Настраивайте их через `producer.properties`. Параметры подключения и безопасности задаются в `bootstrap-servers`, `security`, `ssl` и `properties`. [Свойства Kafka в Spring Boot](https://docs.spring.io/spring-boot/3.5/appendix/application-properties/)
- Consumer собственной Kafka фиксирует offset после ACK от Main или Reserve. Если обе недоступны, consumer приостанавливает вычитку на `audit.backup-kafka-pause` с сохранением членства в группе, затем повторяет доставку. Если резервная запись нового события в собственную Kafka тоже не удалась, приложение пишет ошибку в лог и завершает подтверждение исключением. `AuditStats` отдельно учитывает успешные и неуспешные резервные записи в Kafka.
- При штатной остановке `@PreDestroy` пытается записать неподтверждённые события в собственную Kafka. Бюджет на остановку аудита настраивается через `audit.shutdown-timeout` и по умолчанию равен 30 секундам. Заложите его после ожидания остановки HTTP в общий бюджет завершения пода.
- При принудительном завершении процесса возможна потеря событий из памяти. После неизвестного результата Kafka или падения до фиксации offset возможна повторная доставка с тем же UUID.

## Проверки

```powershell
mvn test
docker compose up -d --wait kafka-main kafka-reserve kafka-backup
mvn -Pdocker-it verify
```

Модульные тесты проверяют подтверждение Kafka, сброс 300 событий и `@PreDestroy`. Docker-профиль временно останавливает брокеры из локального Compose. Он проверяет переключение на Reserve, запись в собственную Kafka, вычитку после восстановления брокера аудита, фиксацию offset и отказ всех трёх брокеров.
