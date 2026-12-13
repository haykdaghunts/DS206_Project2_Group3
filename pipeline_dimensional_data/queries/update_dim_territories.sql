SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimTerritories: SCD3 with delete. Only TerritoryDescription keeps a prior value,
-- TerritoryCode and RegionID are overwritten.
-- A row quarantined by validation in this run is not a real removal, so it is kept.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @now DATETIME2 = SYSUTCDATETIME();
DECLARE @changes TABLE (action NVARCHAR(10));

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING {database_name}.{schema_name}.{staging_table} AS SRC
    ON DST.TerritoryID_NK = SRC.TerritoryID
WHEN MATCHED AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk
                  OR DST.source_execution_id IS NULL OR EXISTS (
        SELECT SRC.TerritoryDescription COLLATE Latin1_General_100_BIN2,
               SRC.TerritoryCode COLLATE Latin1_General_100_BIN2,
               SRC.RegionID
        EXCEPT
        SELECT DST.TerritoryDescription_Current, DST.TerritoryCode, DST.RegionID_NK
    )) THEN
    UPDATE SET DST.TerritoryDescription_Prior =
                   CASE WHEN EXISTS (SELECT SRC.TerritoryDescription COLLATE Latin1_General_100_BIN2
                                     EXCEPT SELECT DST.TerritoryDescription_Current)
                        THEN DST.TerritoryDescription_Current
                        ELSE DST.TerritoryDescription_Prior END,
               DST.TerritoryDescription_ChangedAt =
                   CASE WHEN EXISTS (SELECT SRC.TerritoryDescription COLLATE Latin1_General_100_BIN2
                                     EXCEPT SELECT DST.TerritoryDescription_Current)
                        THEN @now
                        ELSE DST.TerritoryDescription_ChangedAt END,
               DST.TerritoryDescription_Current = SRC.TerritoryDescription,
               DST.TerritoryCode = SRC.TerritoryCode,
               DST.RegionID_NK = SRC.RegionID,
               DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
               DST.source_execution_id = @execution_id
WHEN NOT MATCHED BY TARGET THEN
    INSERT (TerritoryID_NK, TerritoryDescription_Current, TerritoryDescription_Prior,
            TerritoryDescription_ChangedAt, TerritoryCode, RegionID_NK, SOR_SK, staging_raw_id_nk, source_execution_id)
    VALUES (SRC.TerritoryID, SRC.TerritoryDescription, NULL, NULL, SRC.TerritoryCode, SRC.RegionID,
            @sor_sk, SRC.staging_raw_id_sk, @execution_id)
OUTPUT $action INTO @changes (action);

-- Remove absent members from the active dimension, retaining their
-- original SK and attributes for historical fact joins in the same transaction.
DELETE DST
OUTPUT deleted.* INTO {database_name}.{schema_name}.{table_name}_Archive
FROM {database_name}.{schema_name}.{table_name} DST
WHERE NOT EXISTS (SELECT 1 FROM {database_name}.{schema_name}.{staging_table} SRC
                  WHERE SRC.TerritoryID = DST.TerritoryID_NK)
  AND NOT EXISTS (
        SELECT 1 FROM {database_name}.audit.validation_errors AS V
        WHERE V.execution_id = @execution_id AND V.staging_table = '{staging_table}' AND V.severity = 'CRITICAL'
          AND (JSON_VALUE(V.row_payload, '$.TerritoryID') IS NULL
               OR (V.field_name = 'TerritoryID' AND V.error_message NOT LIKE 'Duplicate primary key %')
               OR JSON_VALUE(V.row_payload, '$.TerritoryID') = DST.TerritoryID_NK
          )
    );
DECLARE @rows_deleted INT = @@ROWCOUNT;

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       @rows_deleted AS rows_deleted
FROM @changes;
