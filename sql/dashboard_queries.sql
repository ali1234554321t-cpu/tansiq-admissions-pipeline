-- Datasets used by the dashboard (Databricks AI/BI dashboard or Power BI)

-- kpis
SELECT COUNT(*) AS students, SUM(is_placed) AS placed, COUNT(*) - SUM(is_placed) AS unplaced,
       ROUND(100 * SUM(is_placed) / COUNT(*), 1) AS placed_pct
FROM workspace.tansiq_gold.fact_admission;

-- cutoffs
SELECT college_name, faculty, region, seats, admitted, fill_rate_pct, cutoff_score
FROM workspace.tansiq_gold.college_cutoffs
ORDER BY cutoff_score DESC;

-- admitted_by_area
SELECT g.egypt_area, c.faculty, COUNT(*) AS admitted
FROM workspace.tansiq_gold.fact_admission f
JOIN workspace.tansiq_gold.dim_student s ON f.student_id = s.student_id
JOIN workspace.tansiq_gold.dim_governorate g ON s.governorate = g.governorate
JOIN workspace.tansiq_gold.dim_college c ON f.college_id = c.college_id
WHERE f.is_placed = 1
GROUP BY g.egypt_area, c.faculty;

-- choice_got
SELECT CONCAT('Choice ', choice_number) AS choice, choice_number, COUNT(*) AS students
FROM workspace.tansiq_gold.fact_admission
WHERE is_placed = 1
GROUP BY choice_number
ORDER BY choice_number;

-- by_score_band
SELECT s.score_band, s.score_band_order, COUNT(*) AS students,
       ROUND(100 * SUM(f.is_placed) / COUNT(*), 1) AS placed_pct
FROM workspace.tansiq_gold.fact_admission f
JOIN workspace.tansiq_gold.dim_student s ON f.student_id = s.student_id
GROUP BY s.score_band, s.score_band_order
ORDER BY s.score_band_order;

-- per_day
SELECT CONCAT('Day ', submitted_day) AS day, submitted_day, COUNT(*) AS applications
FROM workspace.tansiq_gold.fact_admission
GROUP BY submitted_day
ORDER BY submitted_day;
