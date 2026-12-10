from datetime import date
from decimal import Decimal

import pytest

import mt103
from mt103 import (
    BAD_CURRENCY,
    BAD_DATE,
    BAD_RECEIVER_BIC,
    BAD_SENDER_BIC,
    NON_POSITIVE_AMOUNT,
    UNPARSEABLE,
    parse,
    validate,
)

# Exactly what the Go producer emits for a valid message and for each injected fault
# (see swift/events_test.go TestApplyFault, which builds the same strings).
VALID = "{1:F01DEUTDEDB}{2:I103CHASUS33X}{4::32A:261210USD12.50-}"
FAULTS = {
    "bad_bic": "{1:F01BANK1}{2:I103CHASUS33X}{4::32A:261210USD12.50-}",
    "bad_currency": "{1:F01DEUTDEDB}{2:I103CHASUS33X}{4::32A:261210ZZZ12.50-}",
    "non_positive_amount": "{1:F01DEUTDEDB}{2:I103CHASUS33X}{4::32A:261210USD-13.50-}",
    "bad_date": "{1:F01DEUTDEDB}{2:I103CHASUS33X}{4::32A:991399USD12.50-}",
}


def test_valid_message_parses_and_passes():
    msg, reasons = validate(VALID)
    assert reasons == []
    assert msg.sender == "DEUTDEDB"
    assert msg.receiver == "CHASUS33"
    assert msg.value_date == date(2026, 12, 10)
    assert msg.currency == "USD"
    assert msg.amount == Decimal("12.50")


@pytest.mark.parametrize("fault", sorted(FAULTS))
def test_each_injected_fault_is_caught_by_its_own_reason_only(fault):
    _, reasons = validate(FAULTS[fault])
    assert reasons == [mt103.REASON_FOR_FAULT[fault]]


def test_every_fault_kind_has_a_reason():
    assert set(mt103.REASON_FOR_FAULT) == set(FAULTS)


@pytest.mark.parametrize("raw", ["", "   ", "hello", "{1:F01DEUTDEDB}", VALID.replace("{4:", "{3:")])
def test_wrong_shape_is_unparseable(raw):
    assert parse(raw) is None
    assert validate(raw) == (None, [UNPARSEABLE])


def test_all_problems_are_reported_together():
    raw = "{1:F01BANK1}{2:I103X}{4::32A:991399ZZZ0.00-}"
    _, reasons = validate(raw)
    assert reasons == [BAD_SENDER_BIC, BAD_RECEIVER_BIC, BAD_CURRENCY, NON_POSITIVE_AMOUNT, BAD_DATE]


@pytest.mark.parametrize(
    "bic, ok",
    [
        ("DEUTDEDB", True),
        ("DEUTDEDBFRA", True),  # 11 characters: with a branch code
        ("HSBCHKHH", True),
        ("BANK1", False),
        ("DEUTDEDBF", False),  # 9 characters
        ("deutdedb", False),
        ("1EUTDEDB", False),  # bank code must be letters
    ],
)
def test_bic_rules(bic, ok):
    raw = VALID.replace("DEUTDEDB", bic)
    _, reasons = validate(raw)
    assert (BAD_SENDER_BIC not in reasons) == ok


def test_eleven_character_receiver_ending_in_x():
    _, reasons = validate("{1:F01DEUTDEDB}{2:I103CHASUS33XXXX}{4::32A:261210USD12.50-}")
    assert reasons == []


@pytest.mark.parametrize(
    "amount, ok",
    [("12.50", True), ("12,50", True), ("0.01", True), ("0.00", False), ("0", False), ("-1", False), ("abc", False)],
)
def test_amount_rules(amount, ok):
    _, reasons = validate(VALID.replace("12.50", amount))
    assert (NON_POSITIVE_AMOUNT not in reasons) == ok


@pytest.mark.parametrize(
    "date_text, ok",
    [("240229", True), ("250229", False), ("261231", True), ("261301", False), ("260100", False)],
)
def test_date_rules(date_text, ok):
    _, reasons = validate(VALID.replace("261210", date_text))
    assert (BAD_DATE not in reasons) == ok


@pytest.mark.parametrize("currency, ok", [("USD", True), ("EUR", True), ("INR", True), ("ZZZ", False), ("XXX", False)])
def test_currency_rules(currency, ok):
    _, reasons = validate(VALID.replace("USD", currency))
    assert (BAD_CURRENCY not in reasons) == ok
