"""Parse and validate the simulated MT103 messages that pimon produces.

A message looks like ``{1:F01DEUTDEDB}{2:I103CHASUS33X}{4::32A:261210USD12.50-}``:
block 1 holds the sender BIC, block 2 the receiver BIC, and block 4 field 32A the value
date (YYMMDD), currency (ISO 4217) and amount. Only these fields are checked; the
simulation does not produce the rest of a real MT103.

``validate`` returns every problem it finds, never just the first, so the lakehouse can
quarantine a row with all of its reasons.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

# Reasons a message can fail. Kept as constants so the pipeline and tests share them.
UNPARSEABLE = "unparseable"
BAD_SENDER_BIC = "bad_sender_bic"
BAD_RECEIVER_BIC = "bad_receiver_bic"
BAD_CURRENCY = "bad_currency"
NON_POSITIVE_AMOUNT = "non_positive_amount"
BAD_DATE = "bad_date"

# Which reason should catch each fault the Go producer injects (PIMON_BAD_RATE).
# The producer only ever breaks the sender BIC.
REASON_FOR_FAULT = {
    "bad_bic": BAD_SENDER_BIC,
    "bad_currency": BAD_CURRENCY,
    "non_positive_amount": NON_POSITIVE_AMOUNT,
    "bad_date": BAD_DATE,
}

# 4 letters bank code, 2 letters country, 2 letters/digits location, optional 3 for branch.
BIC_RE = re.compile(r"^[A-Z]{4}[A-Z]{2}[A-Z0-9]{2}([A-Z0-9]{3})?$")

MESSAGE_RE = re.compile(
    r"^\{1:F01(?P<sender>[^}]*)\}"
    r"\{2:I103(?P<receiver>[^}]*?)X?\}"
    r"\{4::32A:(?P<date>[^A-Z]{6})(?P<currency>[A-Z]{3})(?P<amount>[^}]*?)-?\}$"
)

# Active ISO 4217 currency codes (fund and precious-metal codes left out on purpose).
ISO_4217 = frozenset(
    """
    AED AFN ALL AMD ANG AOA ARS AUD AWG AZN BAM BBD BDT BGN BHD BIF BMD BND BOB BRL BSD BTN
    BWP BYN BZD CAD CDF CHF CLP CNY COP CRC CUP CVE CZK DJF DKK DOP DZD EGP ERN ETB EUR FJD
    FKP GBP GEL GHS GIP GMD GNF GTQ GYD HKD HNL HTG HUF IDR ILS INR IQD IRR ISK JMD JOD JPY
    KES KGS KHR KMF KPW KRW KWD KYD KZT LAK LBP LKR LRD LSL LYD MAD MDL MGA MKD MMK MNT MOP
    MRU MUR MVR MWK MXN MYR MZN NAD NGN NIO NOK NPR NZD OMR PAB PEN PGK PHP PKR PLN PYG QAR
    RON RSD RUB RWF SAR SBD SCR SDG SEK SGD SHP SLE SOS SRD SSP STN SVC SYP SZL THB TJS TMT
    TND TOP TRY TTD TWD TZS UAH UGX USD UYU UZS VES VND VUV WST XAF XCD XOF XPF YER ZAR ZMW
    ZWG
    """.split()
)


@dataclass(frozen=True)
class MT103:
    sender: str
    receiver: str
    value_date: date | None  # None when the date text is not a real date
    date_text: str
    currency: str
    amount: Decimal | None  # None when the amount text is not a number


def parse(raw: str) -> MT103 | None:
    """Split a message into its fields, or return None if it does not have the MT103 shape."""
    m = MESSAGE_RE.match(raw.strip()) if raw else None
    if not m:
        return None
    try:
        value_date = datetime.strptime(m["date"], "%y%m%d").date()
    except ValueError:
        value_date = None
    try:
        amount = Decimal(m["amount"].replace(",", "."))
        if not amount.is_finite():
            amount = None
    except InvalidOperation:
        amount = None
    return MT103(
        sender=m["sender"],
        receiver=m["receiver"],
        value_date=value_date,
        date_text=m["date"],
        currency=m["currency"],
        amount=amount,
    )


def validate(raw: str) -> tuple[MT103 | None, list[str]]:
    """Return the parsed message and every reason it fails (an empty list means valid)."""
    msg = parse(raw)
    if msg is None:
        return None, [UNPARSEABLE]
    reasons = []
    if not BIC_RE.match(msg.sender):
        reasons.append(BAD_SENDER_BIC)
    if not BIC_RE.match(msg.receiver):
        reasons.append(BAD_RECEIVER_BIC)
    if msg.currency not in ISO_4217:
        reasons.append(BAD_CURRENCY)
    if msg.amount is None or msg.amount <= 0:
        reasons.append(NON_POSITIVE_AMOUNT)
    if msg.value_date is None:
        reasons.append(BAD_DATE)
    return msg, reasons
