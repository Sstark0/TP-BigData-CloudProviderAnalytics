-- Serving FinOps en Cassandra/AstraDB (E2-08, D-17).
-- El keyspace cloud_analytics se crea desde el portal de Astra: AstraDB no acepta CREATE KEYSPACE por CQL.
-- Se puede ejecutar más de una vez (IF NOT EXISTS).

-- Consulta 1: costos y requests diarios de una organización por servicio en un rango de fechas.
--   Partición = org_id: todas las filas que pide la consulta están en una sola partición.
--   Clustering = usage_date DESC, service: el rango de fechas se resuelve con una lectura secuencial y los días
--   más recientes salen primero. Una fila por (org_id, usage_date, service): el grano del mart de Gold.
CREATE TABLE IF NOT EXISTS cloud_analytics.org_daily_usage_by_service (
    org_id               text,
    usage_date           date,
    service              text,
    org_name             text,
    plan_tier            text,
    industry             text,
    daily_cost_usd       decimal,
    requests             double,
    cpu_hours            double,
    storage_gb_hours     double,
    genai_tokens         bigint,
    carbon_kg            double,
    events               int,
    resources_active     int,
    negative_cost_events int,
    negative_cost_usd    decimal,
    unit_inferred_events int,
    late_events          int,
    carbon_coverage      double,
    gold_run_id          text,
    loaded_at            timestamp,
    PRIMARY KEY ((org_id), usage_date, service)
) WITH CLUSTERING ORDER BY (usage_date DESC, service ASC);

-- Consulta 2: Top-N servicios por costo acumulado en los últimos 14 días para una organización.
--   Cassandra solo ordena por columnas de clustering y no agrupa por service en la tabla anterior, así que el
--   ranking llega calculado desde Spark (gold/top_services_by_org_14d) y cost_rank es columna de clustering:
--   la consulta es una lectura directa con LIMIT N, sin agregar ni ordenar en el cliente.
CREATE TABLE IF NOT EXISTS cloud_analytics.top_services_by_org_14d (
    org_id           text,
    window_end_date  date,
    cost_rank        int,
    service          text,
    cost_usd         decimal,
    requests         double,
    days_with_usage  int,
    window_days      int,
    window_complete  boolean,
    gold_run_id      text,
    loaded_at        timestamp,
    PRIMARY KEY ((org_id), window_end_date, cost_rank)
) WITH CLUSTERING ORDER BY (window_end_date DESC, cost_rank ASC);

-- Consultas 3, 4 y 5 (entrega final, D-25). Las tres tablas siguen el mismo patrón:
--   Partición = scope: 'all' para el total de organizaciones u org_id para una sola. Cada consulta lee una partición,
--   y la misma consulta sirve para el total o para una organización cambiando solo el valor de scope.
--   Clustering = la fecha, DESC: el rango se lee en orden y los días o meses más recientes salen primero.
--   Las filas llegan agregadas desde Spark (gold/*_by_scope): Cassandra no agrupa entre particiones ni calcula
--   tasas sobre varias filas.

-- Consulta 3: tickets críticos y tasa de SLA incumplido por día.
CREATE TABLE IF NOT EXISTS cloud_analytics.support_daily_by_scope (
    scope                     text,
    ticket_date               date,
    scope_name                text,
    tickets                   int,
    critical_tickets          int,
    tickets_sla_breached      int,
    critical_sla_breached     int,
    sla_breach_rate           double,
    critical_sla_breach_rate  double,
    gold_run_id               text,
    loaded_at                 timestamp,
    PRIMARY KEY ((scope), ticket_date)
) WITH CLUSTERING ORDER BY (ticket_date DESC);

-- Consulta 4: revenue mensual en USD con créditos e impuestos aplicados (política B de FX, D-08).
CREATE TABLE IF NOT EXISTS cloud_analytics.revenue_by_scope_month (
    scope          text,
    month          date,
    scope_name     text,
    invoices       int,
    organizations  int,
    subtotal_usd   decimal,
    credits_usd    decimal,
    taxes_usd      decimal,
    revenue_usd    decimal,
    gold_run_id    text,
    loaded_at      timestamp,
    PRIMARY KEY ((scope), month)
) WITH CLUSTERING ORDER BY (month DESC);

-- Consulta 5: tokens y costo estimado de genai por día. genai_tokens es NULL los días sin tokens medidos (D-24).
CREATE TABLE IF NOT EXISTS cloud_analytics.genai_daily_by_scope (
    scope            text,
    usage_date       date,
    scope_name       text,
    genai_tokens     bigint,
    genai_cost_usd   decimal,
    organizations    int,
    events           int,
    token_events     int,
    tokens_coverage  double,
    gold_run_id      text,
    loaded_at        timestamp,
    PRIMARY KEY ((scope), usage_date)
) WITH CLUSTERING ORDER BY (usage_date DESC);
