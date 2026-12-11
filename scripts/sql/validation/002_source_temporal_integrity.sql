-- Fail source-quality validation if an entity appears to transact before creation.
DO $$
DECLARE
    v_customer_violations BIGINT;
    v_product_violations BIGINT;
BEGIN
    SELECT COUNT(*) INTO v_customer_violations
      FROM source.customers AS c
      JOIN (
          SELECT customer_id, MIN(order_date) AS first_transaction
            FROM source.orders GROUP BY customer_id
      ) AS f USING (customer_id)
     WHERE c.created_at > f.first_transaction;

    SELECT COUNT(*) INTO v_product_violations
      FROM source.products AS p
      JOIN (
          SELECT oi.product_id, MIN(o.order_date) AS first_transaction
            FROM source.order_items AS oi
            JOIN source.orders AS o ON o.order_id = oi.order_id
           GROUP BY oi.product_id
      ) AS f USING (product_id)
     WHERE p.created_at > f.first_transaction;

    RAISE NOTICE 'Temporal integrity: customer violations=%, product violations=%',
        v_customer_violations, v_product_violations;

    IF v_customer_violations > 0 OR v_product_violations > 0 THEN
        RAISE EXCEPTION
            'Source temporal integrity failed: customers=%, products=%',
            v_customer_violations, v_product_violations;
    END IF;
END
$$;
