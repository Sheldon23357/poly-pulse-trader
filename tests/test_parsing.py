from decimal import Decimal

from polymarket_trader.clients.clob import OrderBookClient
from polymarket_trader.clients.gamma import GammaClient


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class FakeClient:
    def __init__(self, payload):
        self.payload = payload

    def get(self, path, params):
        assert path == "/events"
        assert params == {"tag_id": 2}
        return FakeResponse(self.payload)


def test_gamma_parses_jsonish_outcomes_and_tokens():
    client = GammaClient("https://example.com")
    market = client._parse_market(
        {
            "id": "1",
            "conditionId": "0xabc",
            "slug": "test-market",
            "question": "Will it work?",
            "active": True,
            "closed": False,
            "acceptingOrders": True,
            "liquidityNum": "123.45",
            "volumeNum": "456.78",
            "bestBid": "0.49",
            "bestAsk": "0.51",
            "spread": "0.02",
            "orderMinSize": 5,
            "orderPriceMinTickSize": 0.01,
            "outcomes": '["Yes", "No"]',
            "clobTokenIds": '["token_yes", "token_no"]',
            "outcomePrices": '["0.5", "0.5"]',
        }
    )
    client.close()
    assert market.tokens[0].outcome == "Yes"
    assert market.tokens[0].token_id == "token_yes"
    assert market.liquidity == Decimal("123.45")


def test_clob_book_sorts_top_of_book():
    client = OrderBookClient("https://example.com")
    book = client._parse_book(
        "token",
        {
            "asset_id": "token",
            "market": "0xabc",
            "bids": [{"price": "0.20", "size": "5"}, {"price": "0.30", "size": "5"}],
            "asks": [{"price": "0.80", "size": "5"}, {"price": "0.70", "size": "5"}],
            "min_order_size": "5",
            "tick_size": "0.01",
        },
    )
    client.close()
    assert book.best_bid.price == Decimal("0.30")
    assert book.best_ask.price == Decimal("0.70")
    assert book.spread == Decimal("0.40")


def test_gamma_flattens_events_and_preserves_event_tags():
    client = GammaClient("https://example.com")
    client._client = FakeClient(  # type: ignore[assignment]
        [
            {
                "id": "event-1",
                "title": "Event title",
                "tags": [{"label": "Politics"}],
                "markets": [{"id": "market-1", "question": "Will it happen?"}],
            }
        ]
    )

    markets = client._fetch_event_markets({"tag_id": 2})

    assert markets == [
        {
            "id": "market-1",
            "question": "Will it happen?",
            "tags": [{"label": "Politics"}],
            "eventId": "event-1",
            "eventTitle": "Event title",
        }
    ]
