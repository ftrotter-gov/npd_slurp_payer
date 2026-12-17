#!/usr/bin/env python3
"""
Offline NPI validation.

A National Provider Identifier is a 10-digit number whose 10th digit is a Luhn
check digit computed over the first 9 digits with the fixed prefix "80840"
prepended (the ISO 7812 issuer prefix CMS assigns to NPIs). This module validates
that check digit and NOTHING ELSE -- it is DETERMINISTIC and makes NO network call.
The NPPES registry lookup is deliberately OFF: NPI validity here means "well-formed
per the published check-digit algorithm", not "registered".

Ref: CMS "NPI Check Digit Calculation" (Luhn / ISO 7812, prefix 80840).
"""

import re

_NPI_RE = re.compile(r"^\d{10}$")
_NPI_PREFIX = "80840"


def _luhn_check_digit(*, payload: str) -> int:
    """Standard Luhn check digit for a numeric payload: double every second digit
    from the right, subtract 9 if >9, sum, then (10 - sum % 10) % 10."""
    total = 0
    for i, ch in enumerate(reversed(payload)):
        d = int(ch)
        if i % 2 == 0:  # rightmost payload digit is doubled first
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return (10 - (total % 10)) % 10


def is_valid_npi(*, npi) -> bool:
    """
    True iff `npi` is a 10-digit string whose final digit matches the NPI check
    digit computed over the first 9 digits with the 80840 prefix. Accepts int or
    str; any non-10-digit input is False.
    """
    if npi is None:
        return False
    s = str(npi).strip()
    if not _NPI_RE.match(s):
        return False
    expected = _luhn_check_digit(payload=_NPI_PREFIX + s[:9])
    return expected == int(s[9])
