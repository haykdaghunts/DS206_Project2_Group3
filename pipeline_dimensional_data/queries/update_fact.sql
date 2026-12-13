SET NOCOUNT ON;
DECLARE @start_date DATE = ?, @end_date DATE = ?, @execution_id UNIQUEIDENTIFIER = ?;
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = 'staging_raw_OrderDetails');
DECLARE @changes TABLE (action NVARCHAR(10));

-- rows_read = order lines inside the date window, before the surrogate-key filter
DECLARE @rows_read INT = (
    SELECT COUNT(*)
    FROM {database_name}.{schema_name}.staging_raw_OrderDetails OD
    JOIN {database_name}.{schema_name}.staging_raw_Orders O ON O.OrderID = OD.OrderID
    WHERE CAST(O.OrderDate AS DATE) BETWEEN @start_date AND @end_date);

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING (
    SELECT OD.OrderID, OD.ProductID, OD.UnitPrice, OD.Quantity, OD.Discount,
           OD.staging_raw_id_sk,
           C.CustomerID_SK, E.EmployeeID_SK, P.ProductID_SK, S.ShipperID_SK, T.TerritoryID_SK,
           CAST(O.OrderDate AS DATE)    AS OrderDate,
           CAST(O.RequiredDate AS DATE) AS RequiredDate,
           CAST(O.ShippedDate AS DATE)  AS ShippedDate,
           O.Freight, O.ShipCity, O.ShipCountry
    FROM {database_name}.{schema_name}.staging_raw_OrderDetails OD
    JOIN {database_name}.{schema_name}.staging_raw_Orders O ON O.OrderID = OD.OrderID
    LEFT JOIN {database_name}.{schema_name}.DimCustomers   C ON C.CustomerID_NK  = O.CustomerID AND C.IsCurrent = 1
    LEFT JOIN {database_name}.{schema_name}.DimProducts    P ON P.ProductID_NK   = OD.ProductID AND P.IsCurrent = 1
    LEFT JOIN {database_name}.{schema_name}.DimEmployees   E ON E.EmployeeID_NK  = O.EmployeeID
    LEFT JOIN {database_name}.{schema_name}.DimShippers    S ON S.ShipperID_NK   = O.ShipVia
    LEFT JOIN {database_name}.{schema_name}.DimTerritories T ON T.TerritoryID_NK = O.TerritoryID
    WHERE CAST(O.OrderDate AS DATE) BETWEEN @start_date AND @end_date
      AND C.CustomerID_SK  IS NOT NULL
      AND P.ProductID_SK   IS NOT NULL
      AND E.EmployeeID_SK  IS NOT NULL
      AND S.ShipperID_SK   IS NOT NULL
      AND T.TerritoryID_SK IS NOT NULL
) AS SRC
   ON DST.OrderID_NK = SRC.OrderID AND DST.ProductID_NK = SRC.ProductID
WHEN NOT MATCHED BY TARGET THEN
    INSERT (OrderID_NK, ProductID_NK, CustomerID_SK, EmployeeID_SK, ProductID_SK, ShipperID_SK,
            TerritoryID_SK, OrderDate, RequiredDate, ShippedDate, UnitPrice, Quantity, Discount,
            Freight, ShipCity, ShipCountry, SOR_SK, staging_raw_id_sk, execution_id)
    VALUES (SRC.OrderID, SRC.ProductID, SRC.CustomerID_SK, SRC.EmployeeID_SK, SRC.ProductID_SK,
            SRC.ShipperID_SK, SRC.TerritoryID_SK, SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate,
            SRC.UnitPrice, SRC.Quantity, SRC.Discount, SRC.Freight, SRC.ShipCity, SRC.ShipCountry,
            @sor_sk, SRC.staging_raw_id_sk, @execution_id)
WHEN MATCHED AND EXISTS (
        SELECT SRC.CustomerID_SK, SRC.EmployeeID_SK, SRC.ProductID_SK, SRC.ShipperID_SK, SRC.TerritoryID_SK,
               SRC.OrderDate, SRC.RequiredDate, SRC.ShippedDate, SRC.UnitPrice, SRC.Quantity,
               SRC.Discount, SRC.Freight, SRC.ShipCity, SRC.ShipCountry
        EXCEPT
        SELECT DST.CustomerID_SK, DST.EmployeeID_SK, DST.ProductID_SK, DST.ShipperID_SK, DST.TerritoryID_SK,
               DST.OrderDate, DST.RequiredDate, DST.ShippedDate, DST.UnitPrice, DST.Quantity,
               DST.Discount, DST.Freight, DST.ShipCity, DST.ShipCountry) THEN
    UPDATE SET DST.CustomerID_SK  = SRC.CustomerID_SK,
               DST.EmployeeID_SK  = SRC.EmployeeID_SK,
               DST.ProductID_SK   = SRC.ProductID_SK,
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
               DST.execution_id   = @execution_id
-- no WHEN NOT MATCHED BY SOURCE: the fact is a snapshot, rows outside the window are never touched
OUTPUT $action INTO @changes(action);

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       0 AS rows_deleted
FROM @changes;
