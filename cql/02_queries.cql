-- Las cinco consultas mínimas de la consigna (§7.4). Ejecutar en el CQL Console de Astra.
-- El "hoy" es el último día con datos (31/08/2025). Las consultas 1 y 2 usan la organización de mayor costo, igual
-- que las consultas de referencia de evidence/entrega2/e2_07_gold_finops.json. Las consultas 3 a 5 usan el total
-- de organizaciones (scope = 'all'); para una organización, se reemplaza 'all' por su org_id.

-- Consulta 1: costos y requests diarios por servicio de una organización, últimos 7 días.
SELECT usage_date, service, daily_cost_usd, requests
FROM cloud_analytics.org_daily_usage_by_service
WHERE org_id = 'org_53lc58dr'
  AND usage_date >= '2025-08-25' AND usage_date <= '2025-08-31';

-- Consulta 2: top 5 servicios por costo acumulado en los 14 días que terminan el 31/08/2025.
SELECT cost_rank, service, cost_usd, requests, days_with_usage
FROM cloud_analytics.top_services_by_org_14d
WHERE org_id = 'org_53lc58dr' AND window_end_date = '2025-08-31'
LIMIT 5;

-- Consulta 3: tickets críticos y tasa de SLA incumplido por día, últimos 30 días (02/08 al 31/08/2025).
SELECT ticket_date, critical_tickets, tickets, tickets_sla_breached, sla_breach_rate, critical_sla_breach_rate
FROM cloud_analytics.support_daily_by_scope
WHERE scope = 'all'
  AND ticket_date >= '2025-08-02' AND ticket_date <= '2025-08-31';

-- Consulta 4: revenue mensual en USD con créditos e impuestos aplicados.
SELECT month, invoices, subtotal_usd, credits_usd, taxes_usd, revenue_usd
FROM cloud_analytics.revenue_by_scope_month
WHERE scope = 'all';

-- Consulta 5: tokens y costo estimado de genai por día (tokens vacíos = días sin medición, eventos v1).
SELECT usage_date, genai_tokens, genai_cost_usd, organizations, tokens_coverage
FROM cloud_analytics.genai_daily_by_scope
WHERE scope = 'all';
