"""E3: luật kết hợp trên tập đơn nhỏ có kết quả biết trước.

Đơn hợp lệ: {A,B}, {A,B,B} (B lặp trong đơn -> chỉ tính một lần), {A,C}, {B,C}, {A} (1 sản phẩm -> loại).
Đơn hủy {B,C} cũng bị loại. Còn 4 giỏ:
  support: A=3/4, B=3/4, C=2/4, AB=2/4, AC=1/4, BC=1/4
  A=>B: support 0.5, confidence 0.5/0.75 = 0.6667, lift 0.6667/0.75 = 0.8889
  C=>A: support 0.25, confidence 0.25/0.5 = 0.5,  lift 0.5/0.75 = 0.6667
"""
import pytest
from conftest import clean, line

from batch.association_rules import mine
from common import metrics

ORDERS = [
    line("R1", "A", 1, 100000), line("R1", "B", 1, 50000),
    line("R2", "A", 1, 100000), line("R2", "B", 2, 50000), line("R2", "B", 1, 50000),  # B trùng trong đơn
    line("R3", "A", 1, 100000), line("R3", "C", 1, 200000),
    line("R4", "B", 1, 50000), line("R4", "C", 1, 200000),
    line("R5", "A", 1, 100000),
    line("R6", "B", 1, 50000, status="cancelled"), line("R6", "C", 1, 200000, status="cancelled"),
]


@pytest.fixture(scope="module")
def baskets(spark, products):
    return metrics.baskets(clean(spark, products, ORDERS)).cache()


def _rules(baskets, s, c):
    _, rules = mine(baskets, s, c)
    return {(tuple(r["antecedent"]), tuple(r["consequent"])): r for r in rules.collect()}


def test_baskets_exclude_single_item_and_cancelled(baskets):
    items = sorted(tuple(r["items"]) for r in baskets.collect())
    assert items == [("A", "B"), ("A", "B"), ("A", "C"), ("B", "C")]


def test_support_confidence_lift(baskets):
    r = _rules(baskets, 0.2, 0.0)
    ab = r[(("A",), ("B",))]
    assert ab["support"] == pytest.approx(0.5)
    assert ab["confidence"] == pytest.approx(2 / 3)
    assert ab["lift"] == pytest.approx((2 / 3) / 0.75)
    ca = r[(("C",), ("A",))]
    assert ca["support"] == pytest.approx(0.25)
    assert ca["confidence"] == pytest.approx(0.5)
    assert ca["lift"] == pytest.approx(0.5 / 0.75)


def test_thresholds_filter_rules(baskets):
    assert set(_rules(baskets, 0.3, 0.5)) == {(("A",), ("B",)), (("B",), ("A",))}
    assert set(_rules(baskets, 0.2, 0.5)) == {(("A",), ("B",)), (("B",), ("A",)),
                                              (("C",), ("A",)), (("C",), ("B",))}
