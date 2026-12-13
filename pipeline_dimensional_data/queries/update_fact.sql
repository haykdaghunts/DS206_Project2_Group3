SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @start_date DATE = ?, @end_date DATE = ?, @execution_id UNIQUEIDENTIFIER = ?;
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = 'staging_raw_OrderDetails');
DECLARE @changes TABLE (action NVARCHAR(10));

{fact_source}

DECLARE @rows_read INT = (SELECT COUNT(*) FROM @src WHERE OrderDate BETWEEN @start_date AND @end_date);

-- A replacement product is a new line but still belongs to the same order.
-- Reuse the order's original customer version unless its natural key changed.
UPDATE R SET CustomerID_SK = Previous.CustomerID_SK
FROM @src R
JOIN (
    SELECT F.OrderID_NK, C.CustomerID_NK, MIN(F.CustomerID_SK) AS CustomerID_SK
    FROM {database_name}.{schema_name}.{table_name} F
    JOIN {database_name}.{schema_name}.DimCustomers C ON C.CustomerID_SK = F.CustomerID_SK
    GROUP BY F.OrderID_NK, C.CustomerID_NK
) Previous ON Previous.OrderID_NK = R.OrderID AND Previous.CustomerID_NK = R.CustomerID
WHERE R.error_reason = '' AND R.CustomerID_SK <> Previous.CustomerID_SK;

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING (SELECT * FROM @src WHERE error_reason = '') AS SRC
   ON DST.OrderID_NK = SRC.OrderID AND DST.ProductID_NK = SRC.ProductID
WHEN NOT MATCHED BY TARGET THEN
    INSERT (OrderID_NK, ProductID_NK, CustomerID_SK, EmployeeID_SK, ProductID_SK, ShipperID_SK,
            TerritoryID_SK, OrderDate, RequiredDate, ShippedDate, UnitPrice, Quantity, Discount,
            Freight, ShipCity, ShipCountry, SOR_SK, staging_raw_id_sk, execution_id)
    VALUES (SRC.OrderID, SRC.ProductID, SRC.CustomerID_SK, SRC.EmployeeID_SK, SRC.ProductID_SK,
            SRC.ShipperID_SK, SRC.TerritoryID_SK, SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate,
            SRC.UnitPrice, SRC.Quantity, SRC.Discount, SRC.Freight, SRC.ShipCity, SRC.ShipCountry,
            @sor_sk, SRC.staging_raw_id, @execution_id)
-- A matched line keeps its original product version.
-- On the first post-upgrade load, attach legacy rows to a real source map.
WHEN MATCHED AND (EXISTS (
        SELECT SRC.CustomerID_SK, SRC.EmployeeID_SK, SRC.ShipperID_SK, SRC.TerritoryID_SK,
               SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate, SRC.UnitPrice, SRC.Quantity,
               SRC.Discount, SRC.Freight, SRC.ShipCity, SRC.ShipCountry, SRC.staging_raw_id
        EXCEPT
        SELECT DST.CustomerID_SK, DST.EmployeeID_SK, DST.ShipperID_SK, DST.TerritoryID_SK,
               DST.OrderDate, DST.RequiredDate, DST.ShippedDate, DST.UnitPrice, DST.Quantity,
               DST.Discount, DST.Freight, DST.ShipCity, DST.ShipCountry, DST.staging_raw_id_sk)
    OR (@has_row_map = 1 AND NOT EXISTS (
        SELECT 1 FROM {database_name}.audit.source_rows M
        WHERE M.execution_id = DST.execution_id AND M.SOR_SK = DST.SOR_SK
          AND M.staging_raw_id_sk = DST.staging_raw_id_sk))) THEN
    UPDATE SET DST.CustomerID_SK  = SRC.CustomerID_SK,
               DST.EmployeeID_SK  = SRC.EmployeeID_SK,
               DST.ShipperID_SK   = SRC.ShipperID_SK,
               DST.TerritoryID_SK = SRC.TerritoryID_SK,
               DST.OrderDate      = SRC.OrderDate,
               DST.RequiredDate   = SRC.RequiredDate,
               DST.ShippedDate    = SRC.ShippedDate,
               DST.UnitPrice      = SRC.UnitPrice,
               DST.Quantity       = SRC.Quantity,
               DST.Discount       = SRC.Discount,
               DST.Freight        = SRC.Freight,
               DST.ShipCity       = SRC.ShipCity,
               DST.ShipCountry    = SRC.ShipCountry,
               DST.staging_raw_id_sk = SRC.staging_raw_id,
               DST.loaded_at      = SYSUTCDATETIME(),
               DST.execution_id   = @execution_id
-- Reconcile superseded keys only for orders with a trusted replacement in
-- this window. Missing headers, empty orders and rejected updates retain history.
WHEN NOT MATCHED BY SOURCE
     AND EXISTS (SELECT 1 FROM @src R WHERE R.OrderID = DST.OrderID_NK AND R.error_reason = '')
     AND NOT EXISTS (SELECT 1 FROM @src R WHERE R.OrderID = DST.OrderID_NK AND R.error_reason <> '')
    THEN DELETE
OUTPUT $action INTO @changes(action);

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       ISNULL(SUM(CASE WHEN action = 'DELETE' THEN 1 ELSE 0 END), 0) AS rows_deleted
FROM @changes;
