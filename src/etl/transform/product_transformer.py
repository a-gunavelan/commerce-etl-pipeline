"""Product source-record validation."""
from etl.transform.record_utils import require_columns


def transform_products(rows):
    return require_columns(rows, entity="products", required=("product_id", "updated_at"))
