-- Repair synthetic customer/product creation timestamps so that the first
-- observed transaction is not earlier than the entity's creation timestamp.
-- This migration is idempotent and does not delete or recreate source data.

BEGIN;

DO $$
DECLARE
    v_customer_updates BIGINT := 0;
    v_product_updates BIGINT := 0;
BEGIN
    UPDATE source.customers AS c
       SET created_at = first_tx.first_transaction - INTERVAL '1 microsecond',
           updated_at = GREATEST(
               clock_timestamp(),
               COALESCE(c.updated_at, '-infinity'::timestamptz) + INTERVAL '1 microsecond'
           )
      FROM (
          SELECT customer_id, MIN(order_date) AS first_transaction
            FROM source.orders
           GROUP BY customer_id
      ) AS first_tx
     WHERE c.customer_id = first_tx.customer_id
       AND c.created_at > first_tx.first_transaction;

    GET DIAGNOSTICS v_customer_updates = ROW_COUNT;

    UPDATE source.products AS p
       SET created_at = first_tx.first_transaction - INTERVAL '1 microsecond',
           updated_at = GREATEST(
               clock_timestamp(),
               COALESCE(p.updated_at, '-infinity'::timestamptz) + INTERVAL '1 microsecond'
           )
      FROM (
          SELECT oi.product_id, MIN(o.order_date) AS first_transaction
            FROM source.order_items AS oi
            JOIN source.orders AS o
              ON o.order_id = oi.order_id
           GROUP BY oi.product_id
      ) AS first_tx
     WHERE p.product_id = first_tx.product_id
       AND p.created_at > first_tx.first_transaction;

    GET DIAGNOSTICS v_product_updates = ROW_COUNT;

    RAISE NOTICE 'Repaired customer rows: %', v_customer_updates;
    RAISE NOTICE 'Repaired product rows: %', v_product_updates;
END
$$;

-- Verify temporal integrity after repair.
-- Any remaining violation will roll back the entire migration.

DO $$
BEGIN
    IF EXISTS (
        SELECT 1
          FROM source.customers AS c
          JOIN (
              SELECT customer_id, MIN(order_date) AS first_transaction
                FROM source.orders
               GROUP BY customer_id
          ) AS f USING (customer_id)
         WHERE c.created_at > f.first_transaction
    ) THEN
        RAISE EXCEPTION 'Customer temporal integrity check failed after repair';
    END IF;

    IF EXISTS (
        SELECT 1
          FROM source.products AS p
          JOIN (
              SELECT oi.product_id, MIN(o.order_date) AS first_transaction
                FROM source.order_items AS oi
                JOIN source.orders AS o ON o.order_id = oi.order_id
               GROUP BY oi.product_id
          ) AS f USING (product_id)
         WHERE p.created_at > f.first_transaction
    ) THEN
        RAISE EXCEPTION 'Product temporal integrity check failed after repair';
    END IF;
END
$$;

COMMIT;

-- Report post-repair counts.
-- Expected chronology_violations = 0 for both entities.

SELECT 'customers' AS entity,
       COUNT(*) AS total_records,
       COUNT(*) FILTER (
           WHERE f.first_transaction IS NOT NULL
       ) AS records_with_transactions,
       COUNT(*) FILTER (
           WHERE c.created_at > f.first_transaction
       ) AS chronology_violations,
       COUNT(*) FILTER (
           WHERE f.first_transaction IS NULL
       ) AS records_without_transactions
  FROM source.customers AS c
  LEFT JOIN (
      SELECT customer_id, MIN(order_date) AS first_transaction
        FROM source.orders
       GROUP BY customer_id
  ) AS f USING (customer_id)

UNION ALL

SELECT 'products',
       COUNT(*),
       COUNT(*) FILTER (
           WHERE f.first_transaction IS NOT NULL
       ),
       COUNT(*) FILTER (
           WHERE p.created_at > f.first_transaction
       ),
       COUNT(*) FILTER (
           WHERE f.first_transaction IS NULL
       )
  FROM source.products AS p
  LEFT JOIN (
      SELECT oi.product_id, MIN(o.order_date) AS first_transaction
        FROM source.order_items AS oi
        JOIN source.orders AS o ON o.order_id = oi.order_id
       GROUP BY oi.product_id
  ) AS f USING (product_id)

ORDER BY entity;