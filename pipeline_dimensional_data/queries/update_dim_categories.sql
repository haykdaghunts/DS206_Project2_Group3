SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimCategories: SCD1 with delete. Changes are overwritten, rows gone from staging are deleted.
-- A row quarantined by validation in this run is not a real removal, so it is kept.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @changes TABLE (action NVARCHAR(10));

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING {database_name}.{schema_name}.{staging_table} AS SRC
    ON DST.CategoryID_NK = SRC.CategoryID
WHEN MATCHED AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk
                  OR DST.source_execution_id IS NULL OR EXISTS (
        SELECT SRC.CategoryName COLLATE Latin1_General_100_BIN2,
               SRC.Description COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT DST.CategoryName, DST.Description
    )) THEN
    UPDATE SET DST.CategoryName = SRC.CategoryName,
               DST.Description = SRC.Description,
               DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
               DST.source_execution_id = @execution_id
WHEN NOT MATCHED BY TARGET THEN
    INSERT (CategoryID_NK, CategoryName, Description, SOR_SK, staging_raw_id_nk, source_execution_id)
    VALUES (SRC.CategoryID, SRC.CategoryName, SRC.Description, @sor_sk, SRC.staging_raw_id_sk, @execution_id)
WHEN NOT MATCHED BY SOURCE AND NOT EXISTS (
        SELECT 1 FROM {database_name}.audit.validation_errors AS V
        WHERE V.execution_id = @execution_id AND V.staging_table = '{staging_table}' AND V.severity = 'CRITICAL'
          AND (JSON_VALUE(V.row_payload, '$.CategoryID') IS NULL
               OR (V.field_name = 'CategoryID' AND V.error_message NOT LIKE 'Duplicate primary key %')
               OR JSON_VALUE(V.row_payload, '$.CategoryID') = CAST(DST.CategoryID_NK AS NVARCHAR(20))
          )
    ) THEN
    DELETE
OUTPUT $action INTO @changes (action);

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       ISNULL(SUM(CASE WHEN action = 'DELETE' THEN 1 ELSE 0 END), 0) AS rows_deleted
FROM @changes;
