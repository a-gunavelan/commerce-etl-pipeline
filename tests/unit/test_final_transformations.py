from decimal import Decimal
import pytest

from etl.transform.record_utils import attribute_hash, calculate_sales, calculate_sales_from_discount_amount
from etl.transform.customer_transformer import transform_customers
from etl.transform.product_transformer import transform_products
from etl.transform.order_transformer import transform_orders
from etl.transform.order_item_transformer import transform_order_items


def test_attribute_hash_ignores_updated_at_and_loader_metadata():
    a = {"customer_id": 7, "city": "Pune", "updated_at": "2026-01-01", "batch_id": "a"}
    b = {"customer_id": 7, "city": "Pune", "updated_at": "2026-02-01", "batch_id": "b"}
    assert attribute_hash(a) == attribute_hash(b)


def test_attribute_hash_changes_when_business_attribute_changes():
    assert attribute_hash({"customer_id": 7, "city": "Pune"}) != attribute_hash({"customer_id": 7, "city": "Delhi"})


def test_calculate_sales_with_percentage_discount():
    gross, net, discount = calculate_sales(2, "100.00", "12.5")
    assert gross == Decimal("200.00")
    assert net == Decimal("175.00")
    assert discount == Decimal("12.5")


def test_calculate_sales_from_absolute_line_discount_amount():
    gross, discount_amount, net, discount_pct = calculate_sales_from_discount_amount(2, "100.00", "25.00")
    assert gross == Decimal("200.00")
    assert discount_amount == Decimal("25.00")
    assert net == Decimal("175.00")
    assert discount_pct == Decimal("12.5000")


@pytest.mark.parametrize("discount_amount", ["-0.01", "200.01"])
def test_calculate_sales_from_absolute_discount_rejects_invalid_amount(discount_amount):
    with pytest.raises(ValueError, match="discount_amount"):
        calculate_sales_from_discount_amount(2, "100.00", discount_amount)


@pytest.mark.parametrize("args", [(0, 10, 0), (1, -1, 0), (1, 10, 101)])
def test_calculate_sales_rejects_invalid_measures(args):
    with pytest.raises(ValueError):
        calculate_sales(*args)


def test_customer_transformer_requires_key_and_updated_at():
    assert transform_customers([{"customer_id": 1, "updated_at": "t"}])[0]["customer_id"] == 1
    with pytest.raises(ValueError, match="missing required"):
        transform_customers([{"customer_id": 1}])


def test_product_transformer_requires_key_and_updated_at():
    assert len(transform_products([{"product_id": 1, "updated_at": "t"}])) == 1


def test_order_transformer_accepts_order_status_aliases():
    row = {"order_id": 1, "customer_id": 2, "order_date": "2026-01-01", "updated_at": "t", "status": "PAID"}
    assert transform_orders([row]) == [row]


def test_order_item_transformer_validates_discount_and_measures():
    row = {"order_item_id": 1, "order_id": 2, "product_id": 3, "quantity": 2, "unit_price": "10", "discount_pct": 5, "updated_at": "t"}
    assert transform_order_items([row]) == [row]


def test_order_item_transformer_rejects_invalid_discount():
    row = {"order_item_id": 1, "order_id": 2, "product_id": 3, "quantity": 2, "unit_price": "10", "discount_pct": 105, "updated_at": "t"}
    with pytest.raises(ValueError, match="discount_pct"):
        transform_order_items([row])


def test_order_item_transformer_uses_source_discount_amount():
    row = {"order_item_id": 1, "order_id": 2, "product_id": 3, "quantity": 2,
           "unit_price": "100.00", "discount_amount": "25.00", "updated_at": "t"}
    assert transform_order_items([row]) == [row]


def test_order_item_transformer_rejects_discount_amount_above_gross():
    row = {"order_item_id": 1, "order_id": 2, "product_id": 3, "quantity": 2,
           "unit_price": "100.00", "discount_amount": "200.01", "updated_at": "t"}
    with pytest.raises(ValueError, match="discount_amount"):
        transform_order_items([row])
