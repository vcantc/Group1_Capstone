-- Dashboard: Real-Time Orders | dataset: payment mix per minute
SELECT `Minute`, `Payment Method`, `Orders`, `Revenue`
FROM gold.v_payment_mix_minute
ORDER BY `Minute` DESC, `Payment Method`
