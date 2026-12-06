IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Dim_Product')
BEGIN
    CREATE TABLE Dim_Product (
        product_key INT IDENTITY(1,1) PRIMARY KEY,
        product_id VARCHAR(100) NOT NULL UNIQUE,
        product_name NVARCHAR(255) NOT NULL,
        category NVARCHAR(100) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Dim_Date')
BEGIN
    CREATE TABLE Dim_Date (
        date_key INT PRIMARY KEY,
        full_date DATE NOT NULL UNIQUE,
        year_num INT NOT NULL,
        quarter_num INT NOT NULL,
        month_num INT NOT NULL,
        month_name VARCHAR(20) NOT NULL
    );
END;
GO

IF NOT EXISTS (SELECT * FROM sys.tables WHERE name = 'Fact_Customer_Feedback')
BEGIN
    CREATE TABLE Fact_Customer_Feedback (
        feedback_key INT IDENTITY(1,1) PRIMARY KEY,
        review_id VARCHAR(100) NOT NULL UNIQUE,
        product_key INT NOT NULL,
        date_key INT NOT NULL,
        has_original_date BIT NOT NULL DEFAULT 1,
        review_title NVARCHAR(150) NULL,
        language VARCHAR(10) NOT NULL DEFAULT 'en',
        rating INT NULL CHECK (rating IS NULL OR (rating >= 1 AND rating <= 5)),
        ai_rating INT NOT NULL CHECK (ai_rating >= 1 AND ai_rating <= 5),
        sentiment VARCHAR(20) NOT NULL CHECK (sentiment IN ('POSITIVE', 'NEGATIVE', 'NEUTRAL')),
        confidence DECIMAL(5, 4) NOT NULL CHECK (confidence >= 0.00 AND confidence <= 1.00),
        issue_type NVARCHAR(150) NULL,
        source VARCHAR(50) NOT NULL,
        _processed_at DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME(),
        CONSTRAINT FK_Fact_Product FOREIGN KEY (product_key) REFERENCES Dim_Product(product_key),
        CONSTRAINT FK_Fact_Date FOREIGN KEY (date_key) REFERENCES Dim_Date(date_key)
    );

    CREATE INDEX IX_Fact_ProductKey ON Fact_Customer_Feedback(product_key);
    CREATE INDEX IX_Fact_DateKey ON Fact_Customer_Feedback(date_key);
    CREATE INDEX IX_Fact_Sentiment ON Fact_Customer_Feedback(sentiment);
    CREATE INDEX IX_Fact_Language ON Fact_Customer_Feedback(language);
END;
GO
