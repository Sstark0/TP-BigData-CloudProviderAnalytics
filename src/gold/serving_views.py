"""
G7 · Vistas de serving para las consultas 3, 4 y 5 (entrega final, D-25).

    La razón de ser de estas vistas es que Cassandra no puede hacer agregaciones ni cálculos de tasas sobre varias filas.
    En cambio, cada consulta tiene que encontrar su respuesta ya armada en una partición (query-first, D-17). 
    Igual que top_services_by_org_14d para la consulta 2, estas tablas llegan calculadas desde Spark, con el grano exacto que pide cada consulta.

    Cada tabla tiene filas para el total de organizaciones (scope = 'all') y para cada organización (scope = org_id).
    La misma consulta responde para el total o para una organización cambiando solo la clave de partición.
    scope_name dice qué representa la fila: "Todas las organizaciones" o el nombre de la organización.

Tablas
    support_daily_by_scope   (scope, ticket_date)   consulta 3: tickets críticos y tasa de SLA incumplido por día
    revenue_by_scope_month   (scope, month)         consulta 4: revenue mensual en USD con créditos e impuestos
    genai_daily_by_scope     (scope, usage_date)    consulta 5: tokens y costo estimado de genai por día

    Las tasas se recalculan desde los conteos (incumplidos / tickets) y no se promedian las de cada fila de Gold:
    el promedio de tasas daría el mismo peso a un día con 1 ticket que a uno con 20.
    Los tokens siguen la regla de D-24: NULL si ningún evento del día trae tokens medidos.

Conciliación
    Una fila por clave, y la suma del scope 'all' y la suma de los scopes por organización iguales al mart de Gold de
    origen (tickets e incumplidos; facturas y revenue; eventos, tokens y costo).
"""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.io import replace_table
from src.common.runlog import RunLog

PROCESS = "g7_gold_serving_views"
ALL, ALL_NAME = "all", "Todas las organizaciones"
MONEY = "decimal(18,6)"


def _by_scope(df: DataFrame, day: str, aggs: dict) -> DataFrame:
    """Agrega `df` por (scope, day): una fila por organización y día, y una del total ('all') por día."""
    exprs = [column.alias(name) for name, column in aggs.items()]
    org = (df.groupBy(F.col("org_id").alias("scope"), day)
           .agg(F.first("org_name", ignorenulls=True).alias("scope_name"), *exprs))
    total = (df.groupBy(day).agg(*exprs)
             .withColumn("scope", F.lit(ALL)).withColumn("scope_name", F.lit(ALL_NAME)))
    return org.unionByName(total)


def _lineage(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn("gold_processed_ts", F.current_timestamp()).withColumn("gold_run_id", F.lit(run_id))


def support_daily_by_scope(tickets: DataFrame, run_id: str) -> DataFrame:
    critical = F.col("severity") == "critical"
    df = _by_scope(tickets, "ticket_date", {
        "tickets": F.sum("tickets"),
        "critical_tickets": F.sum(F.when(critical, F.col("tickets")).otherwise(0)),
        "tickets_sla_breached": F.sum("tickets_sla_breached"),
        "critical_sla_breached": F.sum(F.when(critical, F.col("tickets_sla_breached")).otherwise(0))})
    return _lineage(df.withColumn("sla_breach_rate", F.round(F.col("tickets_sla_breached") / F.col("tickets"), 4))
                    .withColumn("critical_sla_breach_rate",                 # NULL si ese día no hubo críticos
                                F.round(F.col("critical_sla_breached") / F.col("critical_tickets"), 4)), run_id)


def revenue_by_scope_month(revenue: DataFrame, run_id: str) -> DataFrame:
    money = {c: F.sum(c).cast(MONEY) for c in ("subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd")}
    return _lineage(_by_scope(revenue, "month", {"invoices": F.sum("invoices"),
                                                 "organizations": F.countDistinct("org_id"), **money}), run_id)


def genai_daily_by_scope(genai: DataFrame, run_id: str) -> DataFrame:
    df = _by_scope(genai, "usage_date", {
        "genai_tokens": F.sum("genai_tokens"),               # suma solo de NULL = NULL: la regla de D-24 se mantiene
        "genai_cost_usd": F.sum("genai_cost_usd").cast(MONEY),
        "organizations": F.countDistinct("org_id"),
        "events": F.sum("events"),
        "token_events": F.sum("token_events")})
    return _lineage(df.withColumn("tokens_coverage", F.round(F.col("token_events") / F.col("events"), 4)), run_id)


# vista → (función, mart de Gold de origen, columna de fecha, medidas que se concilian)
VIEWS = {
    "support_daily_by_scope": (support_daily_by_scope, "tickets_by_org_date", "ticket_date",
                               ["tickets", "tickets_sla_breached"]),
    "revenue_by_scope_month": (revenue_by_scope_month, "revenue_by_org_month", "month", ["invoices", "revenue_usd"]),
    "genai_daily_by_scope": (genai_daily_by_scope, "genai_tokens_by_org_date", "usage_date",
                             ["events", "genai_tokens", "genai_cost_usd"]),
}


def _total(df: DataFrame, column: str) -> int:
    """Total entero comparable: los montos en micro-USD (decimales exactos), los conteos tal cual."""
    value = df.agg(F.sum(column)).first()[0]
    if value is None:
        return 0
    return int(round(value * 1_000_000)) if column.endswith("_usd") else int(value)


def build_view(spark: SparkSession, run: RunLog, name: str, source: DataFrame, path) -> DataFrame:
    function, _, day, measures = VIEWS[name]
    run.count(f"{name}.filas", replace_table(function(source, run.run_id), path))
    view = spark.read.parquet(str(path))
    run.count(f"{name}.claves_distintas", view.select("scope", day).distinct().count())
    checks = [run.check_balance(f"{name}.filas", [f"{name}.claves_distintas"])]
    for m in measures:
        suffix = "_micro" if m.endswith("_usd") else ""
        run.count(f"{name}.gold.{m}{suffix}", _total(source, m))
        run.count(f"{name}.all.{m}{suffix}", _total(view.where(F.col("scope") == ALL), m))
        run.count(f"{name}.orgs.{m}{suffix}", _total(view.where(F.col("scope") != ALL), m))
        checks += [run.check_balance(f"{name}.gold.{m}{suffix}", [f"{name}.all.{m}{suffix}"]),
                   run.check_balance(f"{name}.gold.{m}{suffix}", [f"{name}.orgs.{m}{suffix}"])]
    run.add_output(path)
    if not all(checks):
        raise RuntimeError(f"{name} no concilia con su mart de Gold; ver el registro de la ejecución")
    return view


# Consultas 3 a 5 tal como están en cql/02_queries.cql: mismo scope, mismo rango y mismas columnas.
# El "hoy" es el último día con datos (31/08/2025), igual que en las consultas 1 y 2.
LAST_DAY = "2025-08-31"
Q3_FROM = "2025-08-02"                     # 30 días: del 02/08 al 31/08 inclusive
QUERIES = {
    "q3_tickets_criticos_y_sla_ultimos_30_dias": (
        "support_daily_by_scope", f"scope = '{ALL}' AND ticket_date >= '{Q3_FROM}' AND ticket_date <= '{LAST_DAY}'",
        ["ticket_date", "critical_tickets", "tickets", "tickets_sla_breached", "sla_breach_rate",
         "critical_sla_breach_rate"], "ticket_date"),
    "q4_revenue_mensual_usd": (
        "revenue_by_scope_month", f"scope = '{ALL}'",
        ["month", "invoices", "subtotal_usd", "credits_usd", "taxes_usd", "revenue_usd"], "month"),
    "q5_tokens_y_costo_genai_por_dia": (
        "genai_daily_by_scope", f"scope = '{ALL}'",
        ["usage_date", "genai_tokens", "genai_cost_usd", "organizations", "tokens_coverage"], "usage_date"),
}


def reference_queries(views: dict) -> dict:
    """Resultado esperado de las consultas 3 a 5, calculado en Spark sobre las vistas (orden descendente por fecha,
    como el clustering de Cassandra)."""
    def plain(row):
        return {k: (v if isinstance(v, (int, float, bool, type(None))) else str(v)) for k, v in row.asDict().items()}

    return {name: [plain(r) for r in views[view].where(where).select(*columns).orderBy(F.desc(day)).collect()]
            for name, (view, where, columns, day) in QUERIES.items()}
