SET NOCOUNT ON;
SET XACT_ABORT ON;
DECLARE @start_date DATE = ?, @end_date DATE = ?, @execution_id UNIQUEIDENTIFIER = ?;
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = 'staging_raw_OrderDetails');
DECLARE @changes TABLE (action NVARCHAR(10));

{fact_source}

DECLARE @rows_read INT = (SELECT COUNT(*) FROM @src);

-- Matched on the order line (natural key), not on staging_raw_id: staging ids are re-assigned on every
-- load (TRUNCATE + reload), so the same id can point to a different order line in the next run.
MERGE {database_name}.{schema_name}.{table_name} AS DST
USING (SELECT * FROM @src WHERE error_reason <> '') AS SRC
   ON DST.OrderID_NK = SRC.OrderID AND DST.ProductID_NK = SRC.ProductID
WHEN NOT MATCHED BY TARGET THEN
    INSERT (OrderID_NK, ProductID_NK, CustomerID_NK, EmployeeID_NK, ShipVia_NK, TerritoryID_NK,
            OrderDate, RequiredDate, ShippedDate, UnitPrice, Quantity, Discount, Freight,
            error_reason, SOR_SK, staging_raw_id, execution_id)
    VALUES (SRC.OrderID, SRC.ProductID, SRC.CustomerID, SRC.EmployeeID, SRC.ShipVia, SRC.TerritoryID,
            SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate, SRC.UnitPrice, SRC.Quantity, SRC.Discount,
            SRC.Freight, SRC.error_reason, @sor_sk, SRC.staging_raw_id, @execution_id)
-- On the first post-upgrade load, attach legacy rows to a real source map.
WHEN MATCHED AND (EXISTS (
        SELECT SRC.CustomerID, SRC.EmployeeID, SRC.ShipVia, SRC.TerritoryID, SRC.OrderDate,
               SRC.RequiredDate, SRC.ShippedDate, SRC.UnitPrice, SRC.Quantity, SRC.Discount,
               SRC.Freight, SRC.error_reason, SRC.staging_raw_id
        EXCEPT
        SELECT DST.CustomerID_NK, DST.EmployeeID_NK, DST.ShipVia_NK, DST.TerritoryID_NK, DST.OrderDate,
               DST.RequiredDate, DST.ShippedDate, DST.UnitPrice, DST.Quantity, DST.Discount,
               DST.Freight, DST.error_reason, DST.staging_raw_id)
    OR (@has_row_map = 1 AND NOT EXISTS (
        SELECT 1 FROM {database_name}.audit.source_rows M
        WHERE M.execution_id = DST.execution_id AND M.SOR_SK = DST.SOR_SK
          AND M.staging_raw_id_sk = DST.staging_raw_id))) THEN
    UPDATE SET DST.CustomerID_NK  = SRC.CustomerID,
               DST.EmployeeID_NK  = SRC.EmployeeID,
               DST.ShipVia_NK     = SRC.ShipVia,
               DST.TerritoryID_NK = SRC.TerritoryID,
               DST.OrderDate      = SRC.OrderDate,
               DST.RequiredDate   = SRC.RequiredDate,
               DST.ShippedDate    = SRC.ShippedDate,
               DST.UnitPrice      = SRC.UnitPrice,
               DST.Quantity       = SRC.Quantity,
               DST.Discount       = SRC.Discount,
               DST.Freight        = SRC.Freight,
               DST.error_reason   = SRC.error_reason,
               DST.staging_raw_id = SRC.staging_raw_id,
               DST.logged_at      = SYSUTCDATETIME(),
               DST.execution_id   = @execution_id
OUTPUT $action INTO @changes(action);

-- A prior fact does not prove this correction succeeded. Only clear an
-- attempted line that now resolves, or a removed line within our scope.
DELETE ER
FROM {database_name}.{schema_name}.{table_name} ER
LEFT JOIN {database_name}.{schema_name}.staging_raw_Orders O ON O.OrderID = ER.OrderID_NK
WHERE EXISTS (SELECT 1 FROM @src R
              WHERE R.OrderID = ER.OrderID_NK AND R.ProductID = ER.ProductID_NK AND R.error_reason = '')
   OR (NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.staging_raw_OrderDetails OD
                   WHERE OD.OrderID = ER.OrderID_NK AND OD.ProductID = ER.ProductID_NK)
       AND (COALESCE(CAST(O.OrderDate AS DATE), ER.OrderDate) BETWEEN @start_date AND @end_date
            OR (O.OrderDate IS NULL AND ER.OrderDate IS NULL)));
DECLARE @rows_deleted INT = @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       @rows_deleted AS rows_deleted
FROM @changes;
