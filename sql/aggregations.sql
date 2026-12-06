CREATE OR ALTER VIEW vw_Summary_By_Product AS
SELECT p.product_id, p.product_name, p.category, f.sentiment,
       COUNT(f.feedback_key) AS total_reviews,
       ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_customer_rating,
       ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
       ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence
FROM Fact_Customer_Feedback f
JOIN Dim_Product p ON f.product_key = p.product_key
GROUP BY p.product_id, p.product_name, p.category, f.sentiment;
GO

CREATE OR ALTER VIEW vw_Summary_By_Date AS
SELECT d.full_date, d.year_num, d.quarter_num, d.month_num, d.month_name,
       f.has_original_date, f.sentiment,
       COUNT(f.feedback_key) AS total_reviews,
       ROUND(AVG(CAST(f.rating AS FLOAT)), 2) AS avg_customer_rating,
       ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating
FROM Fact_Customer_Feedback f
JOIN Dim_Date d ON f.date_key = d.date_key
GROUP BY d.full_date, d.year_num, d.quarter_num, d.month_num, d.month_name, f.has_original_date, f.sentiment;
GO

CREATE OR ALTER VIEW vw_Summary_By_Issue AS
SELECT f.issue_type, f.sentiment, f.language, f.source,
       COUNT(f.feedback_key) AS total_reviews,
       ROUND(AVG(CAST(f.ai_rating AS FLOAT)), 2) AS avg_ai_rating,
       ROUND(AVG(CAST(f.confidence AS FLOAT)), 4) AS avg_confidence
FROM Fact_Customer_Feedback f
GROUP BY f.issue_type, f.sentiment, f.language, f.source;
GO
