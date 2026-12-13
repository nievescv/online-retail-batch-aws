-- ============================================================
--  Online Retail II · Consultas de explotación (Amazon Athena)
--  Ejecutar sobre retail_analytics.ventas_limpias
-- ============================================================

-- ------------------------------------------------------------
-- 1. Ingresos y volumen por país
--    Responde a: ¿qué mercados sostienen el negocio?
-- ------------------------------------------------------------
SELECT country,
       COUNT(DISTINCT invoice)                AS total_pedidos,
       SUM(quantity)                          AS unidades_vendidas,
       ROUND(SUM(quantity * price), 2)        AS ingresos_totales
FROM retail_analytics.ventas_limpias
GROUP BY country
ORDER BY ingresos_totales DESC
LIMIT 10;


-- ------------------------------------------------------------
-- 2. Top 10 productos por ingresos
--    Responde a: ¿qué referencias tiran del catálogo?
--    Ojo: DOT y POST son líneas de envío, no producto.
-- ------------------------------------------------------------
SELECT stockcode,
       description,
       SUM(quantity)                          AS unidades_vendidas,
       ROUND(SUM(quantity * price), 2)        AS ingresos_generados
FROM retail_analytics.ventas_limpias
GROUP BY stockcode, description
ORDER BY ingresos_generados DESC
LIMIT 10;


-- ------------------------------------------------------------
-- 3. Valor de vida de los mejores clientes (LTV)
--    Responde a: ¿cuánto aporta cada cliente identificado?
--    Se excluyen los clientes anónimos (customer_id nulo).
-- ------------------------------------------------------------
SELECT customer_id,
       COUNT(DISTINCT invoice)                AS frecuencia_compra,
       ROUND(SUM(quantity * price), 2)        AS valor_total_cliente
FROM retail_analytics.ventas_limpias
WHERE customer_id IS NOT NULL
GROUP BY customer_id
ORDER BY valor_total_cliente DESC
LIMIT 10;
