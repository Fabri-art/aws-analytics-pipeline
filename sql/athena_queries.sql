-- Consultas SQL ejecutadas en Amazon Athena sobre la tabla Parquet
-- Base de datos: fabri_technology_db | Tabla: ventas_procesadas

-- 1. Total de ventas registradas en la tabla procesada
SELECT COUNT(*) AS total_ventas
FROM fabri_technology_db.ventas_procesadas;

-- 2. Top 5 productos con mayores ingresos acumulados
SELECT producto,
       COUNT(*) AS ventas,
       SUM(cantidad) AS unidades,
       ROUND(SUM(total_venta), 2) AS ingresos
FROM fabri_technology_db.ventas_procesadas
GROUP BY producto
ORDER BY ingresos DESC, producto ASC
LIMIT 5;

-- 3. Producto con menor ingreso acumulado
SELECT producto,
       COUNT(*) AS ventas,
       SUM(cantidad) AS unidades,
       ROUND(SUM(total_venta), 2) AS ingresos
FROM fabri_technology_db.ventas_procesadas
GROUP BY producto
ORDER BY ingresos ASC, producto ASC
LIMIT 1;

-- 4. Mes con mayores ingresos acumulados
SELECT date_format(fecha, '%Y-%m') AS mes,
       ROUND(SUM(total_venta), 2) AS ingresos
FROM fabri_technology_db.ventas_procesadas
GROUP BY 1
ORDER BY ingresos DESC, mes ASC
LIMIT 1;

-- 5. Ingreso total acumulado de la empresa
SELECT ROUND(SUM(total_venta), 2) AS ingreso_total_empresa
FROM fabri_technology_db.ventas_procesadas;
