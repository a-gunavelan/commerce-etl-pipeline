-- =============================================
-- SOURCE DATA QUALITY VALIDATION
-- E-COMMERCE ETL PROJECT
-- =============================================

WITH checks AS (

    -- 1. Customer count
    SELECT
        'customer_count' AS check_name,
        COUNT(*)::TEXT AS actual_value,
        'Exactly 1000' AS expected_value,
        CASE
            WHEN COUNT(*) = 1000 THEN 'PASS'
            ELSE 'FAIL'
        END AS status,
        'Total customers' AS details
    FROM source.customers

    UNION ALL

    -- 2. Product count
    SELECT
        'product_count',
        COUNT(*)::TEXT,
        'Exactly 200',
        CASE
            WHEN COUNT(*) = 200 THEN 'PASS'
            ELSE 'FAIL'
        END,
        'Total products'
    FROM source.products

    UNION ALL

    -- 3. Order count
    SELECT
        'order_count',
        COUNT(*)::TEXT,
        'Exactly 5000',
        CASE
            WHEN COUNT(*) = 5000 THEN 'PASS'
            ELSE 'FAIL'
        END,
        'Total orders'
    FROM source.orders

    UNION ALL

    -- 4. Order item count
    SELECT
        'order_item_count',
        COUNT(*)::TEXT,
        'Between 10000 and 15000',
        CASE
            WHEN COUNT(*) BETWEEN 10000 AND 15000
                THEN 'PASS'
            ELSE 'FAIL'
        END,
        'Total order items'
    FROM source.order_items

    UNION ALL

    -- 5. Duplicate customer IDs
    SELECT
        'duplicate_customer_ids',
        COUNT(*)::TEXT,
        '0 duplicates',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Duplicate customer identifiers'
    FROM (
        SELECT customer_id
        FROM source.customers
        GROUP BY customer_id
        HAVING COUNT(*) > 1
    ) d

    UNION ALL

    -- 6. Duplicate customer emails
    SELECT
        'duplicate_customer_emails',
        COUNT(*)::TEXT,
        '0 duplicates',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Duplicate email addresses'
    FROM (
        SELECT email
        FROM source.customers
        GROUP BY email
        HAVING COUNT(*) > 1
    ) d

    UNION ALL

    -- 7. Duplicate product IDs
    SELECT
        'duplicate_product_ids',
        COUNT(*)::TEXT,
        '0 duplicates',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Duplicate product identifiers'
    FROM (
        SELECT product_id
        FROM source.products
        GROUP BY product_id
        HAVING COUNT(*) > 1
    ) d

    UNION ALL

    -- 8. Duplicate order IDs
    SELECT
        'duplicate_order_ids',
        COUNT(*)::TEXT,
        '0 duplicates',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Duplicate order identifiers'
    FROM (
        SELECT order_id
        FROM source.orders
        GROUP BY order_id
        HAVING COUNT(*) > 1
    ) d

    UNION ALL

    -- 9. Mandatory customer fields
    SELECT
        'customer_null_fields',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Missing customer names or email'
    FROM source.customers
    WHERE first_name IS NULL OR BTRIM(first_name) = ''
       OR last_name IS NULL OR BTRIM(last_name) = ''
       OR email IS NULL OR BTRIM(email) = ''

    UNION ALL

    -- 10. Mandatory product fields
    SELECT
        'product_null_fields',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Missing product names or categories'
    FROM source.products
    WHERE product_name IS NULL
       OR BTRIM(product_name) = ''
       OR category IS NULL
       OR BTRIM(category) = ''

    UNION ALL

    -- 11. Mandatory order fields
    SELECT
        'order_null_fields',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Missing order dates or statuses'
    FROM source.orders
    WHERE order_date IS NULL
       OR order_status IS NULL
       OR BTRIM(order_status) = ''

    UNION ALL

    -- 12. Orphan customer references
    SELECT
        'orphan_order_customers',
        COUNT(*)::TEXT,
        '0 orphan records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Orders without valid customers'
    FROM source.orders o
    LEFT JOIN source.customers c
        ON o.customer_id = c.customer_id
    WHERE c.customer_id IS NULL

    UNION ALL

    -- 13. Orphan order references
    SELECT
        'orphan_order_items',
        COUNT(*)::TEXT,
        '0 orphan records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Order items without valid orders'
    FROM source.order_items oi
    LEFT JOIN source.orders o
        ON oi.order_id = o.order_id
    WHERE o.order_id IS NULL

    UNION ALL

    -- 14. Orphan product references
    SELECT
        'orphan_order_products',
        COUNT(*)::TEXT,
        '0 orphan records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Order items without valid products'
    FROM source.order_items oi
    LEFT JOIN source.products p
        ON oi.product_id = p.product_id
    WHERE p.product_id IS NULL

    UNION ALL

    -- 15. Invalid product prices
    SELECT
        'negative_product_prices',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Products with negative prices'
    FROM source.products
    WHERE price < 0

    UNION ALL

    -- 16. Invalid quantities
    SELECT
        'invalid_order_quantities',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Order quantities must be positive'
    FROM source.order_items
    WHERE quantity <= 0

    UNION ALL

    -- 17. Invalid discounts
    SELECT
        'invalid_discounts',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Discount cannot be negative or exceed gross amount'
    FROM source.order_items
    WHERE discount_amount < 0
       OR discount_amount > quantity * unit_price

    UNION ALL

    -- 18. Invalid order statuses
    SELECT
        'invalid_order_statuses',
        COUNT(*)::TEXT,
        '0 invalid records',
        CASE WHEN COUNT(*) = 0 THEN 'PASS' ELSE 'FAIL' END,
        'Unexpected order status values'
    FROM source.orders
    WHERE order_status NOT IN (
        'Pending',
        'Processing',
        'Shipped',
        'Delivered',
        'Cancelled'
    )
)

SELECT
    check_name,
    actual_value,
    expected_value,
    status,
    details
FROM checks
ORDER BY check_name;