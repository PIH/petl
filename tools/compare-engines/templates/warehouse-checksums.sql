-- Prints one line for every column of every user table in the warehouse database, tab-separated, in the
-- layout compare-engines uses for digest results:
--   table.column  ok  <row count>  <checksum of the column>  <the column's data type>  (empty x3)
-- The checksum is CHECKSUM_AGG(BINARY_CHECKSUM(column)): it does not depend on row order, and no data
-- value is ever printed. Run with: sqlcmd -d <database> -h -1 -W -s <tab> -b
-- Column types that BINARY_CHECKSUM cannot take are left out.
SET NOCOUNT ON;

DECLARE @sql NVARCHAR(MAX);
DECLARE statements CURSOR LOCAL FAST_FORWARD FOR
    SELECT 'SELECT ''' + REPLACE(c.TABLE_NAME + '.' + c.COLUMN_NAME, '''', '''''') + ''', ''ok'', COUNT(*), '
         + 'CHECKSUM_AGG(BINARY_CHECKSUM(' + QUOTENAME(c.COLUMN_NAME) + ')), '
         + '''' + c.DATA_TYPE + ''', '''', '''', '''' '
         + 'FROM ' + QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME)
    FROM INFORMATION_SCHEMA.COLUMNS c
    JOIN INFORMATION_SCHEMA.TABLES t
      ON t.TABLE_SCHEMA = c.TABLE_SCHEMA AND t.TABLE_NAME = c.TABLE_NAME
    WHERE t.TABLE_TYPE = 'BASE TABLE'
      AND c.DATA_TYPE NOT IN ('text', 'ntext', 'image', 'xml', 'geography', 'geometry', 'hierarchyid')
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
