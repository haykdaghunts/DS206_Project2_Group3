-- Included by both fact tasks. Evaluate the attempted input independently of
-- any last-known-good row with the same key. An undated orphan has no window.
DECLARE @has_row_map BIT = CASE WHEN EXISTS (
    SELECT 1 FROM {database_name}.audit.source_rows
    WHERE execution_id = @execution_id AND SOR_SK = @sor_sk) THEN 1 ELSE 0 END;

DECLARE @src TABLE (
    OrderID INT NOT NULL, ProductID INT NOT NULL, CustomerID NVARCHAR(10), EmployeeID INT, ShipVia INT,
    TerritoryID NVARCHAR(20), OrderDate DATE, RequiredDate DATE, ShippedDate DATE,
    UnitPrice DECIMAL(19,4), Quantity INT, Discount DECIMAL(5,4), Freight DECIMAL(19,4),
    error_reason NVARCHAR(400), staging_raw_id INT, ShipCity NVARCHAR(50), ShipCountry NVARCHAR(50),
    CustomerID_SK INT, EmployeeID_SK INT, ProductID_SK INT, ShipperID_SK INT, TerritoryID_SK INT,
    PRIMARY KEY (OrderID, ProductID));

INSERT INTO @src
SELECT OD.OrderID, OD.ProductID, O.CustomerID, O.EmployeeID, O.ShipVia, O.TerritoryID,
       COALESCE(CAST(O.OrderDate AS DATE), Q.OrderDate), CAST(O.RequiredDate AS DATE), CAST(O.ShippedDate AS DATE),
       OD.UnitPrice, OD.Quantity, OD.Discount, O.Freight,
       CONCAT(
         CASE WHEN O.OrderID IS NULL AND Q.reason IS NOT NULL THEN Q.reason
              WHEN O.OrderID IS NULL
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
       OD.staging_raw_id_sk, O.ShipCity, O.ShipCountry,
       C.CustomerID_SK, E.EmployeeID_SK, P.ProductID_SK, S.ShipperID_SK, T.TerritoryID_SK
FROM {database_name}.{schema_name}.staging_raw_OrderDetails OD
LEFT JOIN {database_name}.{schema_name}.staging_raw_Orders O ON O.OrderID = OD.OrderID
LEFT JOIN {database_name}.{schema_name}.DimCustomers   C ON C.CustomerID_NK  = O.CustomerID AND C.IsCurrent = 1
LEFT JOIN {database_name}.{schema_name}.DimProducts    P ON P.ProductID_NK   = OD.ProductID AND P.IsCurrent = 1
LEFT JOIN {database_name}.{schema_name}.DimEmployees   E ON E.EmployeeID_NK  = O.EmployeeID
LEFT JOIN {database_name}.{schema_name}.DimShippers    S ON S.ShipperID_NK   = O.ShipVia
LEFT JOIN {database_name}.{schema_name}.DimTerritories T ON T.TerritoryID_NK = O.TerritoryID
OUTER APPLY (
    SELECT TOP (1) TRY_CONVERT(DATE, JSON_VALUE(V.row_payload, '$.OrderDate')) AS OrderDate,
           LEFT(CONCAT('Quarantined OrderID ', OD.OrderID, ': ', V.field_name, ' - ', V.error_message), 240) AS reason
    FROM {database_name}.audit.validation_errors V
    WHERE O.OrderID IS NULL AND V.execution_id = @execution_id AND V.severity = 'CRITICAL'
      AND V.staging_table = 'staging_raw_Orders'
      AND TRY_CONVERT(INT, JSON_VALUE(V.row_payload, '$.OrderID')) = OD.OrderID
    ORDER BY V.staging_raw_id_sk, V.validation_error_id
) Q
WHERE COALESCE(CAST(O.OrderDate AS DATE), Q.OrderDate) BETWEEN @start_date AND @end_date
   OR (O.OrderID IS NULL AND Q.OrderDate IS NULL);

-- Only a complete, nonempty order can replace an existing snapshot. If an
-- old line would disappear while one of the incoming lines is invalid, defer
-- its siblings too. Otherwise a changed header could split the order across
-- customers or shipping states. New orders can still load valid lines.
DECLARE @incomplete TABLE (OrderID INT NULL);
INSERT INTO @incomplete
SELECT OrderID FROM @src WHERE error_reason <> ''
UNION
SELECT CASE WHEN V.field_name = 'OrderID' THEN NULL
            ELSE TRY_CONVERT(INT, JSON_VALUE(V.row_payload, '$.OrderID')) END
FROM {database_name}.audit.validation_errors V
WHERE V.execution_id = @execution_id AND V.severity = 'CRITICAL'
  AND V.staging_table = 'staging_raw_OrderDetails'
  AND NOT EXISTS (
      SELECT 1 FROM @src R
      WHERE R.OrderID = TRY_CONVERT(INT, JSON_VALUE(V.row_payload, '$.OrderID'))
        AND R.ProductID = TRY_CONVERT(INT, JSON_VALUE(V.row_payload, '$.ProductID')));

UPDATE R SET error_reason = 'Order update deferred: missing prior line and incomplete order details; '
FROM @src R
WHERE R.error_reason = ''
  AND EXISTS (SELECT 1 FROM @incomplete I WHERE I.OrderID = R.OrderID OR I.OrderID IS NULL)
  AND EXISTS (
      SELECT 1 FROM {database_name}.{schema_name}.{fact_table} F
      WHERE F.OrderID_NK = R.OrderID
        AND NOT EXISTS (SELECT 1 FROM @src L
                        WHERE L.OrderID = F.OrderID_NK AND L.ProductID = F.ProductID_NK
                          AND L.error_reason = ''));
