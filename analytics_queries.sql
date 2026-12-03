-- Average length of stay by department (assuming curated admission table)
SELECT department, COUNT(*) AS admission_count,
       AVG(length_of_stay_days) AS average_stay_days
FROM patient_analytics
WHERE status = 'Discharged'
GROUP BY department;

-- Billing by payment status
SELECT payment_status, COUNT(*) AS bill_count, SUM(bill_amount) AS total_billing
FROM billing
GROUP BY payment_status;
