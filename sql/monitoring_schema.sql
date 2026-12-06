-- 1. Pipeline Stage Runs & Execution Time
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Fact_Pipeline_Runs')
BEGIN
    CREATE TABLE Fact_Pipeline_Runs (
        run_metric_key INT IDENTITY(1,1) PRIMARY KEY,
        run_id VARCHAR(100) NOT NULL,
        stage_order INT NOT NULL,
        stage_name VARCHAR(50) NOT NULL,
        started_at DATETIME2 NOT NULL,
        ended_at DATETIME2 NOT NULL,
        duration_seconds DECIMAL(10, 2) NOT NULL,
        records_in BIGINT NOT NULL,
        records_out BIGINT NOT NULL,
        records_dropped BIGINT NOT NULL,
        status VARCHAR(20) NOT NULL,
        run_day_of_week VARCHAR(15) NOT NULL,
        run_hour INT NOT NULL,
        CONSTRAINT UQ_Pipeline_Run_Stage UNIQUE (run_id, stage_name)
    );
    CREATE INDEX IX_PipelineRuns_Stage ON Fact_Pipeline_Runs(stage_name);
    CREATE INDEX IX_PipelineRuns_StartedAt ON Fact_Pipeline_Runs(started_at);
END;
GO

-- 2. Data Quality & Pipeline Error Breakdown
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Fact_Pipeline_Errors')
BEGIN
    CREATE TABLE Fact_Pipeline_Errors (
        error_key INT IDENTITY(1,1) PRIMARY KEY,
        snapshot_date DATE NOT NULL,
        stage_name VARCHAR(50) NOT NULL,
        error_category VARCHAR(100) NOT NULL,
        raw_failure_code VARCHAR(100) NOT NULL,
        error_count BIGINT NOT NULL,
        day_of_week VARCHAR(15) NOT NULL,
        hour_of_day INT NOT NULL,
        CONSTRAINT UQ_Pipeline_Errors UNIQUE (snapshot_date, stage_name, raw_failure_code, day_of_week, hour_of_day)
    );
    CREATE INDEX IX_PipelineErrors_Category ON Fact_Pipeline_Errors(error_category);
END;
GO

-- 3. Hourly & Daily Processing Throughput (Time-Series & Heatmap)
IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Fact_Pipeline_Throughput_Hourly')
BEGIN
    CREATE TABLE Fact_Pipeline_Throughput_Hourly (
        throughput_key INT IDENTITY(1,1) PRIMARY KEY,
        activity_date DATE NOT NULL,
        day_of_week VARCHAR(15) NOT NULL,
        hour_of_day INT NOT NULL,
        layer_name VARCHAR(40) NOT NULL,
        records_processed BIGINT NOT NULL,
        CONSTRAINT UQ_Pipeline_Throughput UNIQUE (activity_date, hour_of_day, layer_name)
    );
    CREATE INDEX IX_Throughput_Date ON Fact_Pipeline_Throughput_Hourly(activity_date);
END;
GO
