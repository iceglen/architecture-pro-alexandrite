# Архитектурное решение по трейсингу

## Контекст и покрытие
Покрыть трейсингом нужно весь путь заказа «снаружи внутрь и обратно»: входной канал (Web/Mobile + API Gateway/BFF), все сервисы, которые меняют состояние заказа, и все асинхронные участки (брокер сообщений + консьюмеры). Точки, где заказ чаще всего «зависает» или «ломается», обычно такие: создание заказа, резервирование/списание, оплата, подтверждение, оркестрация/сага, интеграции с внешними системами (платёжный провайдер, склад/доставка), а также ретраи/дедлеттер очередей.

**Системы/контейнеры, которые следует выделить на схеме и обязательно покрыть трейсингом:**
- Каналы: Web/Mobile, BackOffice/Support UI (если операторские действия меняют заказ).
- Пограничные компоненты: API Gateway / BFF, Auth/SSO (минимально — корреляция).
- Доменные сервисы заказа: Order API/Order Service (источник orderId), Checkout/Cart, Pricing/Promotions (если влияет на итог), Payment, Inventory/Reservation, Delivery/Shipping, Notification.
- Оркестрация: Saga/Workflow/Orchestrator (если есть) или набор асинхронных обработчиков.
- Интеграции и транспорт: Message Broker (Kafka/RabbitMQ), outbox/inbox (если используется), ETL/ESB (если есть), внешние API (payment gateway, logistics provider, ERP/CRM).

## Данные в трейсинге
Чтобы команда могла ответить на вопросы «что происходило» и «где сейчас заказ», в каждый trace/spans стоит стабильно добавлять единый набор атрибутов (часть — в ресурс, часть — в спаны), и строго обеспечить перенос контекста между сервисами (особенно через очереди). Контекст распределённого трейсинга обычно передаётся стандартными заголовками W3C Trace Context `traceparent`/`tracestate` (для HTTP) или их эквивалентами в метаданных (для gRPC/сообщений), чтобы трасса не «рвалась» между компонентами.

**Минимальный набор (рекомендуемый)**
- Идентификаторы корреляции: `trace_id`, `span_id`, `parent_span_id`; бизнес-корреляция: `order.id`, `order.external_id` (если есть), `customer.id` (или хэш), `cart.id`, `payment.id`.
- Текущее состояние и переход: `order.state`, `order.state_prev`, `order.transition`, `order.version` (или `etag`), `idempotency_key`.
- Транспорт: `http.method`, `http.route`, `http.status_code`; для очередей — `messaging.system`, `messaging.destination`, `message.id`, `consumer.group`, `retry.count`, `dlq.flag`.
- Диагностика: `error=true`, `error.type`, `error.code`, `error.where` (service/component), `exception.*` (без PII), `timeout`, `circuit_breaker.open`.
- Тайминги: длительность спана, время ожидания в очереди (если можно измерить), время ретраев.
- Технический контекст: `service.name`, `service.version`, `deployment.environment`, `k8s.pod.name`/`host.name`.

## Мотивация
Трейсинг даст сквозную наблюдаемость заказа: команда сможет быстро понять, на каком шаге и в каком сервисе заказ застрял, и отличить «долго обрабатывается» от «потерялось событие/не дошло сообщение». Это снижает время диагностики инцидентов и количество ручных проверок по логам/таблицам, а также помогает находить «тихие» сбои в асинхронных цепочках (очереди, ретраи, дедлеттер).

**Метрики, на которые влияет внедрение (3–5 примеров)**
- TTR/MTTR по инцидентам заказов (время до обнаружения и до восстановления).
- Доля заказов со «зависанием» > X минут на конкретном шаге (stuck rate по transition).
- End-to-end latency заказа (от “Created” до “Completed/Cancelled”) по сегментам.
- Error rate по ключевым операциям (create/reserve/pay/confirm/ship) и по интеграциям.
- Доля «потерянных» сообщений/несоответствий (создан заказ без последующего события/компенсации).

## Предлагаемое решение (трейсинг + мониторинг)
**Технологии и компоненты**
- Инструментирование сервисов через OpenTelemetry SDK/auto-instrumentation и обязательная настройка распространения контекста (context propagation), чтобы все спаны собирались в один trace при прохождении заказа через границы процессов и сети.
- Единый транспорт экспорта телеметрии: OTLP в OpenTelemetry Collector (endpoint на коллектор обычно задаётся через `OTEL_EXPORTER_OTLP_ENDPOINT`).
- Backend трейсинга: Grafana Tempo (или Jaeger) как хранилище/поиск трейсів; Tempo позиционируется как масштабируемый backend, умеет принимать OpenTelemetry/Jaeger/Zipkin и может работать с объектным хранилищем.
- UI: Grafana (просмотр трейсів + дашборды).

**Автоматический мониторинг прохождения заказа (доп. задание)**
- В OpenTelemetry Collector добавить конвертацию спанов в метрики (spanmetrics connector), чтобы получать Prometheus-совместимые метрики по количеству/ошибкам/латентности спанов без ручного написания метрик в каждом сервисе.
- По этим метрикам строятся алерты: “заказы застряли в state=PAYMENT_PENDING > 15 минут”, “рост ошибок спанов payment.authorize”, “очередь delivery.events: увеличилось время обработки/кол-во ретраев” (алертинг через Prometheus/Alertmanager или аналог).
- Для контроля стоимости/объёма данных включить tail-based sampling в коллекторе (например, сохранять все ошибки и медленные трейсы), что реализуется через tail sampling processor и требует, чтобы все спаны одного trace попадали в один экземпляр коллектора.

**Текстовое обновление C4 (контейнеры и связи) — вставить и заменить имена**
```text
@startuml
!include <C4/C4_Container>
Person(Operator, "Сотрудник поддержки")
Person(Customer, "Покупатель")

System(ShopPlatform, "Платформа заказов")

Container(WebApp, "Web/Mobile", "Frontend")
Container(APIGW, "API Gateway/BFF", "Edge")
Container(OrderSvc, "Order Service", "Orders")
Container(PaymentSvc, "Payment Service", "Payments")
Container(InventorySvc, "Inventory Service", "Stock/Reservation")
Container(DeliverySvc, "Delivery Service", "Shipping")
Container(Broker, "Message Broker", "Kafka/RabbitMQ")
Container(ExtPay, "External Payment Provider", "External")
Container(ExtERP, "ERP/CRM", "External")

' NEW: observability
Container(OtelCollector, "OpenTelemetry Collector", "Telemetry pipeline (OTLP receiver)")
Container(TraceBackend, "Tracing Backend (Tempo/Jaeger)", "Trace storage/query")
Container(Grafana, "Grafana", "Dashboards + trace UI")
Container(Prometheus, "Prometheus", "Metrics store")
Container(Alerting, "Alertmanager/On-call", "Alert routing")

Rel(Customer, WebApp, "Places order")
Rel(WebApp, APIGW, "HTTP (propagate trace context)")
Rel(APIGW, OrderSvc, "HTTP/gRPC (propagate trace context)")
Rel(OrderSvc, Broker, "Publish OrderEvents (inject trace context into message headers)")
Rel(Broker, PaymentSvc, "Consume/produce events (extract/inject context)")
Rel(Broker, InventorySvc, "Consume/produce events (extract/inject context)")
Rel(Broker, DeliverySvc, "Consume/produce events (extract/inject context)")
Rel(PaymentSvc, ExtPay, "API calls (propagate when possible)")
Rel(OrderSvc, ExtERP, "API/async integration")

' NEW telemetry flows
Rel(OrderSvc, OtelCollector, "OTLP traces")
Rel(PaymentSvc, OtelCollector, "OTLP traces")
Rel(InventorySvc, OtelCollector, "OTLP traces")
Rel(DeliverySvc, OtelCollector, "OTLP traces")
Rel(APIGW, OtelCollector, "OTLP traces (optional)")

Rel(OtelCollector, TraceBackend, "Export traces")
Rel(TraceBackend, Grafana, "Query traces")
Rel(OtelCollector, Prometheus, "Expose spanmetrics-derived metrics")
Rel(Prometheus, Grafana, "Dashboards")
Rel(Prometheus, Alerting, "Alerts")
Rel(Operator, Grafana, "Search orderId -> trace")
@enduml
```

## Компромиссы и безопасность
**Компромиссы**
- Трейсинг мало поможет, если не обеспечена сквозная корреляция: отсутствие `order.id`/idempotency key в событиях или невозможность прокинуть контекст через проприетарные интеграции приведут к «разорванным» трейсам и неполному пути заказа.
- Слишком детальная инструментализация (спаны на каждую мелочь) увеличит стоимость хранения и нагрузку; нужен баланс + семплинг, особенно для высоконагруженных эндпойнтов (и политика “всё для ошибок/медленных”).
- Для legacy/вендорских систем доработка может быть дорогой: иногда придётся ограничиться корреляцией через `order.id` в логах/событиях и точечными прокси-спанами вокруг интеграции.

**Безопасность (внутри и снаружи)**
- Доступ к Grafana/trace UI только через корпоративный SSO + RBAC (например, роли “Support”, “SRE”, “Dev”), аудит действий.
- Шифрование в транзите (mTLS/HTTPS) между сервисами и коллектором, а также между коллектором и backend’ом; сегментация сети (collector и хранилище — во внутреннем контуре).
- Защита данных: запрет PII в атрибутах (email/телефон/карты), маскирование/хэширование идентификаторов клиента, политики ретенции и удаления, контроль, какие поля попадают в baggage/attributes.