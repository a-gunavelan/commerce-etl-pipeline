"""Order-item validation and derived sales measures."""
from etl.transform.record_utils import (
    calculate_sales,
    calculate_sales_from_discount_amount,
    require_columns,
)


def transform_order_items(rows):
    result = require_columns(rows, entity="order_items", required=("order_item_id", "order_id", "product_id", "quantity", "unit_price", "updated_at"))
    for number, row in enumerate(result, start=1):
        if "discount_amount" in row:
            calculate_sales_from_discount_amount(
                row["quantity"], row["unit_price"], row.get("discount_amount", 0)
            )
        else:
            discount = row.get("discount_pct", row.get("discount_percent", row.get("discount", 0)))
            calculate_sales(row["quantity"], row["unit_price"], discount)
    return result
