SET NOCOUNT ON;
DECLARE @execution_id UNIQUEIDENTIFIER = ?;
SET XACT_ABORT ON;

-- DimRegion: SCD1. Changed attributes are overwritten, nothing is deleted.
DECLARE @sor_sk INT = (SELECT SOR_SK FROM {database_name}.{schema_name}.{sor_table}
                       WHERE staging_raw_table_name = '{staging_table}');
DECLARE @rows_read INT = (SELECT COUNT(*) FROM {database_name}.{schema_name}.{staging_table});
DECLARE @changes TABLE (action NVARCHAR(10));

MERGE {database_name}.{schema_name}.{table_name} AS DST
USING {database_name}.{schema_name}.{staging_table} AS SRC
    ON DST.RegionID_NK = SRC.RegionID
WHEN MATCHED AND (DST.staging_raw_id_nk <> SRC.staging_raw_id_sk
                  OR DST.source_execution_id IS NULL OR EXISTS (
        SELECT SRC.RegionDescription COLLATE Latin1_General_100_BIN2,
               SRC.RegionCategory COLLATE Latin1_General_100_BIN2,
               SRC.RegionImportance COLLATE Latin1_General_100_BIN2
        EXCEPT
        SELECT DST.RegionDescription, DST.RegionCategory, DST.RegionImportance
    )) THEN
    UPDATE SET DST.RegionDescription = SRC.RegionDescription,
               DST.RegionCategory = SRC.RegionCategory,
               DST.RegionImportance = SRC.RegionImportance,
               DST.staging_raw_id_nk = SRC.staging_raw_id_sk,
               DST.source_execution_id = @execution_id
WHEN NOT MATCHED BY TARGET THEN
    INSERT (RegionID_NK, RegionDescription, RegionCategory, RegionImportance, SOR_SK, staging_raw_id_nk, source_execution_id)
    VALUES (SRC.RegionID, SRC.RegionDescription, SRC.RegionCategory, SRC.RegionImportance,
            @sor_sk, SRC.staging_raw_id_sk, @execution_id)
OUTPUT $action INTO @changes (action);

SELECT @rows_read AS rows_read,
       ISNULL(SUM(CASE WHEN action = 'INSERT' THEN 1 ELSE 0 END), 0) AS rows_inserted,
       ISNULL(SUM(CASE WHEN action = 'UPDATE' THEN 1 ELSE 0 END), 0) AS rows_updated,
       ISNULL(SUM(CASE WHEN action = 'DELETE' THEN 1 ELSE 0 END), 0) AS rows_deleted
FROM @changes;
