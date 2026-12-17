-- The course seed omits the key required for incremental CDC snapshot splits.
USE gmall;
SET @region_ddl = IF(
    EXISTS (SELECT 1 FROM information_schema.table_constraints
            WHERE table_schema = DATABASE() AND table_name = 'base_region'
              AND constraint_type = 'PRIMARY KEY'),
    'SELECT 1', 'ALTER TABLE base_region ADD PRIMARY KEY (id)'
);
PREPARE region_key FROM @region_ddl;
EXECUTE region_key;
DEALLOCATE PREPARE region_key;
