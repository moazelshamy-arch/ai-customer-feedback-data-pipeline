-- CustomerFeedbackDW Pipeline Monitoring DDL (Azure SQL / SQL Server)
-- Idempotent & non-destructive: preserves existing telemetry history.

IF OBJECT_ID(N'dbo.Fact_Pipeline_Runs', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Fact_Pipeline_Runs (
        run_id            NVARCHAR(64)   NOT NULL,
        stage_order       INT            NOT NULL,
        stage_name        NVARCHAR(100)  NOT NULL,
        started_at        DATETIME2      NOT NULL,
        ended_at          DATETIME2      NOT NULL,
        duration_seconds  DECIMAL(12,3)  NOT NULL,
        records_in        BIGINT         NOT NULL,
        records_out       BIGINT         NOT NULL,
        records_dropped   BIGINT         NOT NULL,
        status            NVARCHAR(32)   NOT NULL,
        run_day_of_week   TINYINT        NOT NULL,
        run_hour          TINYINT        NOT NULL,
        CONSTRAINT PK_Fact_Pipeline_Runs PRIMARY KEY (run_id, stage_order, stage_name)
    );
END;
GO

IF OBJECT_ID(N'dbo.Fact_Pipeline_Errors', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Fact_Pipeline_Errors (
        snapshot_date     DATE           NOT NULL,
        stage_name        NVARCHAR(100)  NOT NULL,
        error_category    NVARCHAR(100)  NOT NULL,
        raw_failure_code  NVARCHAR(200)  NOT NULL,
        error_count       BIGINT         NOT NULL,
        day_of_week       TINYINT        NOT NULL,
        hour_of_day       TINYINT        NOT NULL
    );
END;
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'dbo.Fact_Pipeline_Errors')
      AND name = N'IX_Fact_Pipeline_Errors_SnapshotDate'
)
    CREATE NONCLUSTERED INDEX IX_Fact_Pipeline_Errors_SnapshotDate
        ON dbo.Fact_Pipeline_Errors (snapshot_date, stage_name, error_category)
        INCLUDE (error_count);
GO

IF OBJECT_ID(N'dbo.Fact_Pipeline_Throughput_Hourly', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Fact_Pipeline_Throughput_Hourly (
        activity_date      DATE          NOT NULL,
        day_of_week        TINYINT       NOT NULL,
        hour_of_day        TINYINT       NOT NULL,
        layer_name         NVARCHAR(50)  NOT NULL,
        records_processed  BIGINT        NOT NULL
    );
END;
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'dbo.Fact_Pipeline_Throughput_Hourly')
      AND name = N'IX_Fact_Pipeline_Throughput_ActivityDate'
)
    CREATE NONCLUSTERED INDEX IX_Fact_Pipeline_Throughput_ActivityDate
        ON dbo.Fact_Pipeline_Throughput_Hourly (activity_date, layer_name, hour_of_day)
        INCLUDE (records_processed);
GO