-- CustomerFeedbackDW Star Schema DDL (Azure SQL / SQL Server)
-- Idempotent & non-destructive: preserves existing data, monitoring tables, and Power BI views.

IF OBJECT_ID(N'dbo.Dim_Product', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Dim_Product (
        product_key   INT            IDENTITY(1,1) NOT NULL PRIMARY KEY,
        product_id    NVARCHAR(100)  NOT NULL,
        product_name  NVARCHAR(250)  NOT NULL,
        category      NVARCHAR(100)  NOT NULL
    );
END;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes i
    INNER JOIN sys.index_columns ic
        ON i.object_id = ic.object_id AND i.index_id = ic.index_id
    INNER JOIN sys.columns c
        ON ic.object_id = c.object_id AND ic.column_id = c.column_id
    WHERE i.object_id = OBJECT_ID(N'dbo.Dim_Product')
      AND i.is_unique = 1
      AND ic.key_ordinal = 1
      AND c.name = N'product_id'
)
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX UX_Dim_Product_ProductId
        ON dbo.Dim_Product (product_id);
END;
GO

IF OBJECT_ID(N'dbo.Dim_Date', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Dim_Date (
        date_key     INT           NOT NULL PRIMARY KEY,
        full_date    DATE          NOT NULL,
        year_num     INT           NOT NULL,
        quarter_num  INT           NOT NULL,
        month_num    INT           NOT NULL,
        month_name   NVARCHAR(20)  NOT NULL,
        day_num      INT           NULL,
        day_name     NVARCHAR(20)  NULL,
        day_of_week  TINYINT       NULL,
        is_weekend   BIT           NULL
    );
END;
GO

-- Safe additive migrations for existing Dim_Date tables
IF COL_LENGTH(N'dbo.Dim_Date', N'day_num') IS NULL
    ALTER TABLE dbo.Dim_Date ADD day_num INT NULL;
IF COL_LENGTH(N'dbo.Dim_Date', N'day_name') IS NULL
    ALTER TABLE dbo.Dim_Date ADD day_name NVARCHAR(20) NULL;
IF COL_LENGTH(N'dbo.Dim_Date', N'day_of_week') IS NULL
    ALTER TABLE dbo.Dim_Date ADD day_of_week TINYINT NULL;
IF COL_LENGTH(N'dbo.Dim_Date', N'is_weekend') IS NULL
    ALTER TABLE dbo.Dim_Date ADD is_weekend BIT NULL;
GO

-- Backfill newly added Dim_Date attributes deterministically (1900-01-01 = Monday, DATEFIRST-independent)
UPDATE dbo.Dim_Date
SET
    day_num = COALESCE(day_num, DAY(full_date)),
    day_name = COALESCE(day_name, DATENAME(WEEKDAY, full_date)),
    day_of_week = COALESCE(day_of_week, CAST((((DATEDIFF(DAY, '19000101', full_date) % 7) + 7) % 7) + 1 AS TINYINT)),
    is_weekend = COALESCE(
        is_weekend,
        CASE WHEN ((((DATEDIFF(DAY, '19000101', full_date) % 7) + 7) % 7) + 1) >= 6 THEN 1 ELSE 0 END
    )
WHERE day_num IS NULL
   OR day_name IS NULL
   OR day_of_week IS NULL
   OR is_weekend IS NULL;
GO

IF OBJECT_ID(N'dbo.Fact_Customer_Feedback', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Fact_Customer_Feedback (
        feedback_key       BIGINT          IDENTITY(1,1) NOT NULL PRIMARY KEY,
        review_id          NVARCHAR(100)   NOT NULL,
        product_key        INT             NOT NULL,
        date_key           INT             NOT NULL,
        has_original_date  BIT             NOT NULL CONSTRAINT DF_Fact_Feedback_HasOrigDate DEFAULT (0),
        review_title       NVARCHAR(250)   NULL,
        review_text        NVARCHAR(2000)  NULL,
        language           NVARCHAR(20)    NULL,
        rating             TINYINT         NULL,
        ai_rating          TINYINT         NULL,
        sentiment          NVARCHAR(20)    NOT NULL,
        confidence         DECIMAL(5,4)    NULL,
        issue_type         NVARCHAR(50)    NULL,
        source             NVARCHAR(50)    NULL,
        _processed_at      DATETIME2       NOT NULL CONSTRAINT DF_Fact_Feedback_ProcessedAt DEFAULT (SYSUTCDATETIME())
    );
END;
GO

-- Safe additive migration for legacy Fact_Customer_Feedback tables missing review_text
IF COL_LENGTH(N'dbo.Fact_Customer_Feedback', N'review_text') IS NULL
    ALTER TABLE dbo.Fact_Customer_Feedback ADD review_text NVARCHAR(2000) NULL;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.indexes i
    INNER JOIN sys.index_columns ic
        ON i.object_id = ic.object_id AND i.index_id = ic.index_id
    INNER JOIN sys.columns c
        ON ic.object_id = c.object_id AND ic.column_id = c.column_id
    WHERE i.object_id = OBJECT_ID(N'dbo.Fact_Customer_Feedback')
      AND i.is_unique = 1
      AND ic.key_ordinal = 1
      AND c.name = N'review_id'
)
BEGIN
    CREATE UNIQUE NONCLUSTERED INDEX UX_Fact_Customer_Feedback_ReviewId
        ON dbo.Fact_Customer_Feedback (review_id);
END;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.foreign_keys fk
    INNER JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
    INNER JOIN sys.columns c ON fkc.parent_object_id = c.object_id AND fkc.parent_column_id = c.column_id
    WHERE fk.parent_object_id = OBJECT_ID(N'dbo.Fact_Customer_Feedback')
      AND fk.referenced_object_id = OBJECT_ID(N'dbo.Dim_Product')
      AND c.name = N'product_key'
)
BEGIN
    ALTER TABLE dbo.Fact_Customer_Feedback
        WITH CHECK ADD CONSTRAINT FK_Fact_Feedback_Product
        FOREIGN KEY (product_key) REFERENCES dbo.Dim_Product (product_key);
END;
GO

IF NOT EXISTS (
    SELECT 1
    FROM sys.foreign_keys fk
    INNER JOIN sys.foreign_key_columns fkc ON fk.object_id = fkc.constraint_object_id
    INNER JOIN sys.columns c ON fkc.parent_object_id = c.object_id AND fkc.parent_column_id = c.column_id
    WHERE fk.parent_object_id = OBJECT_ID(N'dbo.Fact_Customer_Feedback')
      AND fk.referenced_object_id = OBJECT_ID(N'dbo.Dim_Date')
      AND c.name = N'date_key'
)
BEGIN
    ALTER TABLE dbo.Fact_Customer_Feedback
        WITH CHECK ADD CONSTRAINT FK_Fact_Feedback_Date
        FOREIGN KEY (date_key) REFERENCES dbo.Dim_Date (date_key);
END;
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'dbo.Fact_Customer_Feedback')
      AND name = N'IX_Fact_Feedback_ProductKey'
)
    CREATE NONCLUSTERED INDEX IX_Fact_Feedback_ProductKey
        ON dbo.Fact_Customer_Feedback (product_key)
        INCLUDE (sentiment, rating, ai_rating, confidence, issue_type);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'dbo.Fact_Customer_Feedback')
      AND name = N'IX_Fact_Feedback_DateKey'
)
    CREATE NONCLUSTERED INDEX IX_Fact_Feedback_DateKey
        ON dbo.Fact_Customer_Feedback (date_key)
        INCLUDE (product_key, sentiment, rating, ai_rating, has_original_date);
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE object_id = OBJECT_ID(N'dbo.Fact_Customer_Feedback')
      AND name = N'IX_Fact_Feedback_Sentiment_Issue'
)
    CREATE NONCLUSTERED INDEX IX_Fact_Feedback_Sentiment_Issue
        ON dbo.Fact_Customer_Feedback (sentiment, issue_type)
        INCLUDE (rating, ai_rating, confidence, source);
GO