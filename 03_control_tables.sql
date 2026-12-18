-- Step 2c: control tables aur procedures (healthcaredb)

EXEC(N'CREATE SCHEMA control_schema AUTHORIZATION dbo');

CREATE TABLE control_schema.source_config (
    table_name   varchar(30)  PRIMARY KEY,
    load_mode    varchar(15)  NOT NULL,
    last_success datetime2(3) NULL
);

INSERT INTO control_schema.source_config (table_name, load_mode)
VALUES
('hospitals','FULL'),
('departments','FULL'),
('providers','FULL'),
('patients','INCREMENTAL'),
('insurance_plans','FULL'),
('appointments','INCREMENTAL'),
('encounters','INCREMENTAL'),
('claims','INCREMENTAL'),
('prescriptions','INCREMENTAL'),
('lab_results','INCREMENTAL');

CREATE TABLE control_schema.extract_runs (
    batch_id    varchar(80) NOT NULL,
    table_name  varchar(30) NOT NULL,
    read_rows   bigint      NOT NULL,
    copied_rows bigint      NOT NULL
);

EXEC(N'
CREATE OR ALTER PROCEDURE control_schema.record_extract
    @batch_id    varchar(80),
    @table_name  varchar(30),
    @copied_rows bigint,
    @read_rows   bigint
AS
BEGIN
    INSERT INTO control_schema.extract_runs (batch_id, table_name, read_rows, copied_rows)
    VALUES (@batch_id, @table_name, @read_rows, @copied_rows);
END;
');

EXEC(N'
CREATE OR ALTER PROCEDURE control_schema.commit_batch
    @batch_id        varchar(80),
    @high_watermark  datetime2(3),
    @expected_tables int
AS
BEGIN
    IF (SELECT COUNT(DISTINCT table_name)
        FROM control_schema.extract_runs
        WHERE batch_id = @batch_id) <> @expected_tables
        THROW 50001, ''Table count mismatch. Batch not committed.'', 1;

    UPDATE c
    SET last_success = @high_watermark
    FROM control_schema.source_config c
    JOIN control_schema.extract_runs r ON r.table_name = c.table_name
    WHERE r.batch_id = @batch_id
      AND (c.last_success IS NULL OR c.last_success <= @high_watermark);
END;
');
