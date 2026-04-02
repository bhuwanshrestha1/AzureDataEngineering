-- ================================
-- VIEW: Calendar
-- ================================
CREATE
OR
ALTER VIEW gold.calendar AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/Calendar/', FORMAT = 'PARQUET'
    ) AS query1;

-- ================================
-- VIEW: Customers
-- ================================
CREATE
OR
ALTER VIEW gold.customers AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/Customers/', FORMAT = 'PARQUET'
    ) AS query2;

-- ================================
-- VIEW: Product Categories
-- ================================
CREATE
OR
ALTER VIEW gold.productcategories AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/ProductCategories/', FORMAT = 'PARQUET'
    ) AS query3;

-- ================================
-- VIEW: Product Subcategories
-- ================================
CREATE
OR
ALTER VIEW gold.productsubcategories AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/ProductSubcategories/', FORMAT = 'PARQUET'
    ) AS query4;

-- ================================
-- VIEW: Products
-- ================================
CREATE
OR
ALTER VIEW gold.products AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/Products/', FORMAT = 'PARQUET'
    ) AS query5;

-- ================================
-- VIEW: Returns
-- ================================
CREATE
OR
ALTER VIEW gold.returns AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/Returns/', FORMAT = 'PARQUET'
    ) AS query6;

-- ================================
-- VIEW: Sales
-- ================================
CREATE
OR
ALTER VIEW gold.sales AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/Sales/', FORMAT = 'PARQUET'
    ) AS query7;

-- ================================
-- VIEW: Territories
-- ================================
CREATE
OR
ALTER VIEW gold.territories AS
SELECT *
FROM OPENROWSET (
        BULK 'https://<datastoragelake>.dfs.core.windows.net/silver/Territories/', FORMAT = 'PARQUET'
    ) AS query8;