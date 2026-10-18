-- Dashboard: Governance / Data Quality | dataset: Gold validation results of the latest run
SELECT category, test_id, test_name, severity, status, expected, actual, difference, run_ts
FROM logging.gold_test_results
WHERE run_id = (SELECT max_by(run_id, run_ts) FROM logging.gold_test_results)
ORDER BY status, severity, test_id
