-- Gold layer: dimension and fact tables for the medallion architecture
-- Co-authored with CoCo
USE DATABASE MEDALLION_DB;
USE SCHEMA MEDALLION_DB.GOLD;

-- Dimension: customers
CREATE OR REPLACE TABLE dim_customers AS
SELECT "customer_id" customer_id, "name" name, "region"region, "signup_date"signup_date
FROM MEDALLION_DB.SILVER.stg_customers;

-- Dimension: products
CREATE OR REPLACE TABLE dim_products AS
SELECT "product_id"product_id, "product_name"product_name, "category"category, "unit_price"unit_price
FROM MEDALLION_DB.SILVER.stg_products;

-- Fact table: join orders with product pricing, compute line revenue
CREATE OR REPLACE TABLE fct_orders AS
SELECT
    o."order_id",
    o."customer_id",
    o."product_id",
    o."quantity",
    o."status",
    p.UNIT_PRICE,
    o."quantity" * p.UNIT_PRICE AS line_revenue
FROM MEDALLION_DB.SILVER.stg_orders o
JOIN MEDALLION_DB.GOLD.dim_products p ON o."product_id" = p.PRODUCT_ID
WHERE o."status" != 'cancelled';


