SET NOCOUNT ON;
DECLARE @start_date DATE = ?, @end_date DATE = ?, @execution_id UNIQUEIDENTIFIER = ?;
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = 'staging_raw_OrderDetails');
DECLARE @changes TABLE (action NVARCHAR(10));
DECLARE @rows_deleted INT = 0;

-- Candidate order lines: inside the date window, or orphan lines (no matching order, so no date).
-- Lines that already exist in the fact table are never candidates; that keeps reruns idempotent.
DECLARE @src TABLE (
    OrderID INT, ProductID INT, CustomerID NVARCHAR(10), EmployeeID INT, ShipVia INT,
    TerritoryID NVARCHAR(20), OrderDate DATE, RequiredDate DATE, ShippedDate DATE,
    UnitPrice DECIMAL(19,4), Quantity INT, Discount DECIMAL(5,4), Freight DECIMAL(19,4),
    error_reason NVARCHAR(400), staging_raw_id INT);

INSERT INTO @src
SELECT OD.OrderID, OD.ProductID, O.CustomerID, O.EmployeeID, O.ShipVia, O.TerritoryID,
       CAST(O.OrderDate AS DATE), CAST(O.RequiredDate AS DATE), CAST(O.ShippedDate AS DATE),
       OD.UnitPrice, OD.Quantity, OD.Discount, O.Freight,
       CONCAT(
         CASE WHEN O.OrderID IS NULL
              THEN 'OrderID ' + CAST(OD.OrderID AS NVARCHAR(20))
                   + ' not in staging_raw_Orders (missing or quarantined); ' ELSE '' END,
         CASE WHEN O.OrderID IS NOT NULL AND C.CustomerID_SK IS NULL
              THEN 'Invalid CustomerID ''' + ISNULL(O.CustomerID, 'NULL') + '''; ' ELSE '' END,
         CASE WHEN P.ProductID_SK IS NULL
              THEN 'Invalid ProductID ' + CAST(OD.ProductID AS NVARCHAR(20)) + '; ' ELSE '' END,
         CASE WHEN O.OrderID IS NOT NULL AND E.EmployeeID_SK IS NULL
              THEN 'Invalid EmployeeID ' + ISNULL(CAST(O.EmployeeID AS NVARCHAR(20)), 'NULL') + '; ' ELSE '' END,
         CASE WHEN O.OrderID IS NOT NULL AND S.ShipperID_SK IS NULL
              THEN 'Invalid ShipVia ' + ISNULL(CAST(O.ShipVia AS NVARCHAR(20)), 'NULL') + '; ' ELSE '' END,
         CASE WHEN O.OrderID IS NOT NULL AND T.TerritoryID_SK IS NULL
              THEN 'Invalid TerritoryID ''' + ISNULL(O.TerritoryID, 'NULL') + '''; ' ELSE '' END
       ),
       OD.staging_raw_id_sk
FROM {database_name}.{schema_name}.staging_raw_OrderDetails OD
LEFT JOIN {database_name}.{schema_name}.staging_raw_Orders O ON O.OrderID = OD.OrderID
LEFT JOIN {database_name}.{schema_name}.DimCustomers   C ON C.CustomerID_NK  = O.CustomerID AND C.IsCurrent = 1
LEFT JOIN {database_name}.{schema_name}.DimProducts    P ON P.ProductID_NK   = OD.ProductID AND P.IsCurrent = 1
LEFT JOIN {database_name}.{schema_name}.DimEmployees   E ON E.EmployeeID_NK  = O.EmployeeID
LEFT JOIN {database_name}.{schema_name}.DimShippers    S ON S.ShipperID_NK   = O.ShipVia
LEFT JOIN {database_name}.{schema_name}.DimTerritories T ON T.TerritoryID_NK = O.TerritoryID
WHERE (O.OrderID IS NULL OR CAST(O.OrderDate AS DATE) BETWEEN @start_date AND @end_date)
  AND NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.{fact_table} F
                  WHERE F.OrderID_NK = OD.OrderID AND F.ProductID_NK = OD.ProductID);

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
WHEN MATCHED AND EXISTS (
        SELECT SRC.CustomerID, SRC.EmployeeID, SRC.ShipVia, SRC.TerritoryID, SRC.OrderDate,
               SRC.RequiredDate, SRC.ShippedDate, SRC.UnitPrice, SRC.Quantity, SRC.Discount,
               SRC.Freight, SRC.error_reason, SRC.staging_raw_id
        EXCEPT
        SELECT DST.CustomerID_NK, DST.EmployeeID_NK, DST.ShipVia_NK, DST.TerritoryID_NK, DST.OrderDate,
               DST.RequiredDate, DST.ShippedDate, DST.UnitPrice, DST.Quantity, DST.Discount,
               DST.Freight, DST.error_reason, DST.staging_raw_id) THEN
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
               DST.execution_id   = @execution_id
OUTPUT $action INTO @changes(action);

-- Clean-up: errors that were fixed and are now in the fact table
DELETE ER
FROM {database_name}.{schema_name}.{table_name} ER
WHERE EXISTS (SELECT 1 FROM {database_name}.{schema_name}.{fact_table} F
              WHERE F.OrderID_NK = ER.OrderID_NK AND F.ProductID_NK = ER.ProductID_NK);
SET @rows_deleted = @@ROWCOUNT;

-- Clean-up: errors whose order line is no longer in the source (removed from the workbook, or
-- quarantined by validation, which keeps its own record in audit.validation_errors).
-- Only rows this run is responsible for: inside the window, or orphan lines without an order date.
DELETE ER
FROM {database_name}.{schema_name}.{table_name} ER
WHERE (ER.OrderDate BETWEEN @start_date AND @end_date OR ER.OrderDate IS NULL)
  AND NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.staging_raw_OrderDetails OD
                  WHERE OD.OrderID = ER.OrderID_NK AND OD.ProductID = ER.ProductID_NK);
SET @rows_deleted = @rows_deleted + @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       @rows_deleted AS rows_deleted
FROM @changes;
