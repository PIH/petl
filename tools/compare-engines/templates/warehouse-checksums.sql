-- Prints one line for every column of every user table in the warehouse database, tab-separated, in the
-- layout compare-engines uses for digest results:
--   table.column  ok  <row count>  <checksum of the column>  <the column's data type>  (empty x3)
-- The checksum is <sum>:<non-null count>, where <sum> adds up the first 8 bytes of each value's SHA-256
-- (HASHBYTES of the value as varbinary). A sum does not depend on row order, and unlike CHECKSUM_AGG,
-- which XORs, values that appear an even number of times do not cancel out. No data value is ever
-- printed. Run with: sqlcmd -d <database> -h -1 -W -s <tab> -b
-- text, ntext, image and xml cannot be converted to varbinary directly, so they are cast first (to
-- varchar(max), nvarchar(max), varbinary(max) and nvarchar(max)). geography, geometry and hierarchyid
-- are left out.
SET NOCOUNT ON;

DECLARE @sql NVARCHAR(MAX);
DECLARE statements CURSOR LOCAL FAST_FORWARD FOR
    SELECT 'SELECT ''' + REPLACE(c.TABLE_NAME + '.' + c.COLUMN_NAME, '''', '''''') + ''', ''ok'', COUNT(*), '
         + 'CONCAT(SUM(CAST(CAST(CAST(HASHBYTES(''SHA2_256'', CONVERT(varbinary(max), ' + v.expr + ')) '
         + 'AS binary(8)) AS bigint) AS decimal(38, 0))), '':'', COUNT(' + v.expr + ')), '
         + '''' + c.DATA_TYPE + ''', '''', '''', '''' '
         + 'FROM ' + QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME)
    FROM INFORMATION_SCHEMA.COLUMNS c
    JOIN INFORMATION_SCHEMA.TABLES t
      ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
    CROSS APPLY (SELECT CASE c.DATA_TYPE
                            WHEN 'text' THEN 'CAST(' + QUOTENAME(c.COLUMN_NAME) + ' AS varchar(max))'
                            WHEN 'ntext' THEN 'CAST(' + QUOTENAME(c.COLUMN_NAME) + ' AS nvarchar(max))'
                            WHEN 'xml' THEN 'CAST(' + QUOTENAME(c.COLUMN_NAME) + ' AS nvarchar(max))'
                            WHEN 'image' THEN 'CAST(' + QUOTENAME(c.COLUMN_NAME) + ' AS varbinary(max))'
                            ELSE QUOTENAME(c.COLUMN_NAME)
                        END AS expr) v
    WHERE t.TABLE_TYPE = 'BASE TABLE'
      AND c.DATA_TYPE NOT IN ('geography', 'geometry', 'hierarchyid')
    ORDER BY c.TABLE_SCHEMA, c.TABLE_NAME, c.ORDINAL_POSITION;

OPEN statements;
FETCH NEXT FROM statements INTO @sql;
WHILE @@FETCH_STATUS = 0
BEGIN
    EXEC sp_executesql @sql;
    FETCH NEXT FROM statements INTO @sql;
END;
CLOSE statements;
DEALLOCATE statements;
GO
