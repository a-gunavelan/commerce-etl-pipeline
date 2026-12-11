"""Order source-record validation."""
from etl.transform.record_utils import require_columns


def transform_orders(rows):
    result = require_columns(rows, entity="orders", required=("order_id", "customer_id", "order_date", "updated_at"))
    for number, row in enumerate(result, start=1):
        if not (row.get("order_status") or row.get("status")):
            raise ValueError(f"orders row {number} must include order_status or status")
    return result
