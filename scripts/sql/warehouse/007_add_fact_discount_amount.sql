-- Add the source's absolute line-level discount amount to existing facts.
-- Idempotent migration; existing facts are backfilled from gross minus net.
ALTER TABLE warehouse.fact_order_items
    ADD COLUMN IF NOT EXISTS discount_amount NUMERIC(18,2);

UPDATE warehouse.fact_order_items
   SET discount_amount = ROUND(gross_sales_amount - net_sales_amount, 2)
 WHERE discount_amount IS NULL;

ALTER TABLE warehouse.fact_order_items
    ALTER COLUMN discount_amount SET DEFAULT 0,
    ALTER COLUMN discount_amount SET NOT NULL;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
         WHERE conname = 'ck_fact_order_items_discount_amount'
           AND conrelid = 'warehouse.fact_order_items'::regclass
    ) THEN
        ALTER TABLE warehouse.fact_order_items
            ADD CONSTRAINT ck_fact_order_items_discount_amount
            CHECK (discount_amount >= 0 AND discount_amount <= gross_sales_amount);
    END IF;
END
$$;
