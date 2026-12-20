-- CustomerFeedbackDW Analytical Views for Power BI
-- Uses CREATE OR ALTER VIEW (Azure SQL / SQL Server 2016 SP1+) and safe floating-point ratios.

CREATE OR ALTER VIEW dbo.vw_Summary_By_Product AS
SELECT
    p.product_key,
    p.product_id,
    p.product_name,
    p.category,
    COUNT_BIG(f.review_id) AS total_reviews,
    COALESCE(SUM(CASE WHEN f.sentiment = N'POSITIVE' THEN 1 ELSE 0 END), 0) AS positive_count,
    COALESCE(SUM(CASE WHEN f.sentiment = N'NEUTRAL'  THEN 1 ELSE 0 END), 0) AS neutral_count,
    COALESCE(SUM(CASE WHEN f.sentiment = N'NEGATIVE' THEN 1 ELSE 0 END), 0) AS negative_count,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'POSITIVE' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS positive_pct,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'NEUTRAL' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS neutral_pct,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'NEGATIVE' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS negative_pct,
    ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_rating,
    ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
    ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence,
    ROUND(AVG(CAST(f.rating AS FLOAT)) - AVG(CAST(f.ai_rating AS FLOAT)), 2) AS rating_gap,
    COALESCE(SUM(CASE WHEN f.has_original_date = 1 THEN 1 ELSE 0 END), 0) AS verified_date_reviews
FROM dbo.Dim_Product AS p
LEFT JOIN dbo.Fact_Customer_Feedback AS f
    ON p.product_key = f.product_key
GROUP BY
    p.product_key,
    p.product_id,
    p.product_name,
    p.category;
GO

CREATE OR ALTER VIEW dbo.vw_Summary_By_Date AS
SELECT
    d.date_key,
    d.full_date,
    d.year_num,
    d.quarter_num,
    d.month_num,
    d.month_name,
    d.day_num,
    d.day_name,
    d.day_of_week,
    d.is_weekend,
    COUNT_BIG(f.review_id) AS total_reviews,
    COALESCE(SUM(CASE WHEN f.sentiment = N'POSITIVE' THEN 1 ELSE 0 END), 0) AS positive_count,
    COALESCE(SUM(CASE WHEN f.sentiment = N'NEUTRAL'  THEN 1 ELSE 0 END), 0) AS neutral_count,
    COALESCE(SUM(CASE WHEN f.sentiment = N'NEGATIVE' THEN 1 ELSE 0 END), 0) AS negative_count,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'POSITIVE' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS positive_pct,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'NEUTRAL' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS neutral_pct,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'NEGATIVE' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS negative_pct,
    ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_rating,
    ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
    ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence,
    COUNT(DISTINCT f.product_key) AS distinct_products,
    COALESCE(SUM(CASE WHEN f.has_original_date = 1 THEN 1 ELSE 0 END), 0) AS verified_date_reviews
FROM dbo.Dim_Date AS d
LEFT JOIN dbo.Fact_Customer_Feedback AS f
    ON d.date_key = f.date_key
GROUP BY
    d.date_key,
    d.full_date,
    d.year_num,
    d.quarter_num,
    d.month_num,
    d.month_name,
    d.day_num,
    d.day_name,
    d.day_of_week,
    d.is_weekend;
GO

CREATE OR ALTER VIEW dbo.vw_Summary_By_Issue AS
SELECT
    COALESCE(NULLIF(LTRIM(RTRIM(f.issue_type)), N''), N'General') AS issue_type,
    COUNT_BIG(f.review_id) AS total_reviews,
    COALESCE(SUM(CASE WHEN f.sentiment = N'POSITIVE' THEN 1 ELSE 0 END), 0) AS positive_count,
    COALESCE(SUM(CASE WHEN f.sentiment = N'NEUTRAL'  THEN 1 ELSE 0 END), 0) AS neutral_count,
    COALESCE(SUM(CASE WHEN f.sentiment = N'NEGATIVE' THEN 1 ELSE 0 END), 0) AS negative_count,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'POSITIVE' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS positive_pct,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'NEUTRAL' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS neutral_pct,
    ROUND(
        100.0 * SUM(CASE WHEN f.sentiment = N'NEGATIVE' THEN 1 ELSE 0 END)
        / NULLIF(CAST(COUNT_BIG(f.review_id) AS FLOAT), 0.0),
        2
    ) AS negative_pct,
    ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_rating,
    ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
    ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence,
    COUNT(DISTINCT f.product_key) AS distinct_products,
    ROUND(
        100.0 * COUNT_BIG(f.review_id)
        / NULLIF(CAST(SUM(COUNT_BIG(f.review_id)) OVER () AS FLOAT), 0.0),
        2
    ) AS share_of_all_reviews_pct
FROM dbo.Fact_Customer_Feedback AS f
GROUP BY
    COALESCE(NULLIF(LTRIM(RTRIM(f.issue_type)), N''), N'General');
GO