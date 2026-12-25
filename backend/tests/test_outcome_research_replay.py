from collections import defaultdict
from scripts.research.walnut_disclosure_replay import disclosures, performance


def test_disclosures_use_public_day_and_deduplicate_repeat_purchase():
    item = dict(ticker_normalized="ABC", actor="officer", transaction_type_normalized="open_market_purchase",
                is_director=False, is_officer=True, direct_or_indirect="D", ten_b5_1_flag=False,
                accession_number="filing", filing_date="2025-05-12", transaction_date="2025-05-01",
                normalized_hash="id")
    trades = [dict(type="congress_trade", side="purchase", ticker="ABC", id=1, ts="2025-05-19",
                   dates=dict(filing_date="2025-05-17", trade_date="2025-05-05"))]
    ins, pol = disclosures([item, item, dict(item, actor="other", ten_b5_1_flag=True)], trades,
                           {"insider": {"id": "Common Stock"}, "congress": {"1": {"asset_class": "Stock"}}})
    assert ins["ABC"] == [("2025-05-12", "officer")]
    assert pol["ABC"] == ["2025-05-19"]


def test_mixed_basis_or_missing_exit_is_never_a_zero_return():
    prices = defaultdict(dict)
    prices["ABC"] = {"a": (15, 20, "split"), "b": (110, 120, "other")}
    assert performance(prices, "ABC", "a", "b") is None
    assert performance(prices, "ABC", "a", "c") is None
    prices["ABC"]["b"] = (20, 30, "split")
    assert performance(prices, "ABC", "a", "b") == 100
