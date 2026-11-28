-- Governance singular dbt test: verify customer_360 exposes only tokenized email hashes, never raw emails
SELECT
    ecosystem_user_id,
    email_hash
FROM {{ ref('customer_360') }}
WHERE email_hash IS NOT NULL
  AND (email_hash LIKE '%@%' OR NOT STARTS_WITH(email_hash, 'tok_'))
