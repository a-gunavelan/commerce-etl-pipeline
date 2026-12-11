"""Customer source-record validation."""
from etl.transform.record_utils import require_columns


def transform_customers(rows):
    return require_columns(rows, entity="customers", required=("customer_id", "updated_at"))
