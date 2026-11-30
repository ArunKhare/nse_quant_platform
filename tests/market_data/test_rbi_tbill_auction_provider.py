from __future__ import annotations

import pytest

from nse_quant.market_data import rbi_tbill_auction_provider as provider


def test_rbi_result_parser_extracts_published_date_release_id_price_and_ytm():
    page = b"""
    <html><body>
      Date : Nov 25, 2026
      91-Day, 182-Day and 364-Day T-Bill Auction Result: Cut-off
      T-Bill 91-Day 182-Day 364-Day
      II. Cut-off Price (Rs.) and Implicit Yield at Cut-Off Price
      98.5541 (YTM: 5.8846%) 96.8472 (YTM: 6.5288%) 93.7906 (YTM: 6.6387%)
      Press Release: 2026-2027/1561
    </body></html>
    """

    published, release_id, price, ytm = provider._result_fields(page)

    assert published.isoformat() == "2026-11-25"
    assert release_id == "2026-2027/1561"
    assert price == pytest.approx(98.5541)
    assert ytm == pytest.approx(5.8846)


def test_rbi_notice_parser_extracts_auction_date_and_release_id():
    page = b"""
    <html><body>
      Date : Nov 20, 2026
      Auction of 91-Day, 182-Day and 364-Day Treasury Bills
      Sr. No. Treasury Bill Notified Amount Auction Date Settlement Date
      1 91-Day 8,000 November 25, 2026 (Wednesday) November 26, 2026 (Thursday)
      Press Release: 2026-2027/1536
    </body></html>
    """

    auction_date, release_id = provider._notice_fields(page)

    assert auction_date.isoformat() == "2026-11-25"
    assert release_id == "2026-2027/1536"


def test_rbi_provider_declares_only_reference_proxy_capability():
    adapter = provider.RBI91DayTBillAuctionProvider()

    assert adapter.provider_id == "rbi_tbill_auction"
    assert len(adapter.capabilities) == 1
    assert adapter.capabilities[0].asset_classes == ("reference",)
    assert adapter.capabilities[0].datasets == ("risk_free_rate_proxy",)


def test_rbi_result_parser_fails_closed_when_91_day_ytm_is_missing():
    page = b"""
    <html><body>
      Date : Nov 25, 2026
      91-Day, 182-Day and 364-Day T-Bill Auction Result: Cut-off
      II. Cut-off Price (Rs.) and Implicit Yield at Cut-Off Price
      98.5541 96.8472 93.7906
      Press Release: 2026-2027/1561
    </body></html>
    """

    with pytest.raises(ValueError, match="RBI_TBILL_PROVIDER_91D_RESULT_FIELDS_MISSING"):
        provider._result_fields(page)
