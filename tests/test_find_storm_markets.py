"""Market search filter tests (no network)."""
import find_storm_markets as fsm


def market(question, start, cid, outcomes='["Yes", "No"]'):
    return {"question": question, "startDate": start, "conditionId": cid, "outcomes": outcomes,
            "clobTokenIds": '["1", "2"]', "id": cid, "endDate": "2025-12-01", "closed": True,
            "outcomePrices": '["0", "1"]', "volume": "10"}


def test_to_rows_keeps_storm_markets_of_the_season_once():
    events = [{"title": "e", "markets": [
        market("Will a hurricane form by August 31?", "2025-08-15T00:00:00Z", "a"),
        market("Will a hurricane form by August 31?", "2025-08-15T00:00:00Z", "a"),  # found by two queries
        market("Tulsa Golden Hurricane vs. Rice Owls", "2025-12-01T00:00:00Z", "b"),
        market("Will Melissa become a category 5 hurricane?", "2025-10-23T00:00:00Z", "c"),
        market("Will Melissa Bean be the Democratic Nominee?", "2025-12-19T00:00:00Z", "d"),
        market("Will a hurricane make landfall in Hawaii before 2027?", "2026-07-24T00:00:00Z", "e"),
        market("Hurricane landfall: which state?", "2025-09-01T00:00:00Z", "f", '["Florida", "Texas"]'),
    ]}]
    rows = fsm.to_rows(events, 2025)
    assert [r["condition_id"] for r in rows] == ["a", "c"]
    assert rows[0]["yes_token"] == "1"
