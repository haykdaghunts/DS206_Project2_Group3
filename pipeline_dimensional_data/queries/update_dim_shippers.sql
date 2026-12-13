SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimShippers: SCD1. Changed attributes are overwritten, nothing is deleted.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @changes TABLE (action NVARCHAR(10));

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING {database_name}.{schema_name}.{staging_table} AS SRC
    ON DST.ShipperID_NK = SRC.ShipperID
WHEN MATCHED AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk
                  OR DST.source_execution_id IS NULL OR EXISTS (
        SELECT SRC.CompanyName COLLATE Latin1_General_100_BIN2,
               SRC.Phone COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT DST.CompanyName, DST.Phone
    )) THEN
    UPDATE SET DST.CompanyName = SRC.CompanyName,
               DST.Phone = SRC.Phone,
               DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
               DST.source_execution_id = @execution_id
WHEN NOT MATCHED BY TARGET THEN
    INSERT (ShipperID_NK, CompanyName, Phone, SOR_SK, staging_raw_id_nk, source_execution_id)
    VALUES (SRC.ShipperID, SRC.CompanyName, SRC.Phone, @sor_sk, SRC.staging_raw_id_sk, @execution_id)
OUTPUT $action INTO @changes (action);

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       ISNULL(SUM(CASE WHEN action = 'DELETE' THEN 1 ELSE 0 END), 0) AS rows_deleted
FROM @changes;
