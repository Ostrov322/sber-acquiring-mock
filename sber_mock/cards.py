"""Card validation and public Sberbank Gateway v1.1.13 test card catalog."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import re

from .logging_setup import mask_pan_value


@dataclass(frozen=True)
class TestCardProfile:
    pan: str
    expiry_yyyymm: str
    cvc: str
    payment_system: str
    label: str
    requires_3ds: bool = False
    acs_code: str = "111111"
    fixed_balance: int | None = None
    decline_action_code: int | None = None
    decline_description: str = ""


# Official public test cards published in Sberbank Gateway documentation (v1.1.13)
PUBLIC_TEST_CARDS: dict[str, TestCardProfile] = {
    "2202205000012424": TestCardProfile(
        pan="2202205000012424",
        expiry_yyyymm="203505",
        cvc="669",
        payment_system="MIR",
        label="MIR 3DS 2.0 Frictionless (Approve)",
        requires_3ds=False,
    ),
    "2202205300068092": TestCardProfile(
        pan="2202205300068092",
        expiry_yyyymm="203112",
        cvc="583",
        payment_system="MIR",
        label="MIR 3DS 2.0 Challenge (100 RUB limit, ACS 111111)",
        requires_3ds=True,
        acs_code="111111",
        fixed_balance=10_000,
    ),
    "4006800900962514": TestCardProfile(
        pan="4006800900962514",
        expiry_yyyymm="203005",
        cvc="706",
        payment_system="VISA",
        label="VISA 3DS 1.0 Challenge (ACS 111111)",
        requires_3ds=True,
        acs_code="111111",
    ),
    "5469980100048525": TestCardProfile(
        pan="5469980100048525",
        expiry_yyyymm="203112",
        cvc="041",
        payment_system="MASTERCARD",
        label="MasterCard 3DS 1.0 Challenge (ACS 111111)",
        requires_3ds=True,
        acs_code="111111",
    ),
    "2202206100040083": TestCardProfile(
        pan="2202206100040083",
        expiry_yyyymm="203112",
        cvc="061",
        payment_system="MIR",
        label="MIR No 3DS (Instant Approve)",
        requires_3ds=False,
    ),
    "2202206000270541": TestCardProfile(
        pan="2202206000270541",
        expiry_yyyymm="202805",
        cvc="123",
        payment_system="MIR",
        label="MIR Corporate 3DS Challenge (ACS 111111)",
        requires_3ds=True,
        acs_code="111111",
    ),
    "2202205000060910": TestCardProfile(
        pan="2202205000060910",
        expiry_yyyymm="202806",
        cvc="810",
        payment_system="MIR",
        label="MIR Insufficient Funds (Error 116)",
        requires_3ds=True,
        acs_code="111111",
        decline_action_code=116,
        decline_description="Insufficient funds",
    ),
    "2202202107593166": TestCardProfile(
        pan="2202202107593166",
        expiry_yyyymm="202206",
        cvc="123",
        payment_system="MIR",
        label="MIR Expired Card (Error 101)",
        requires_3ds=False,
        decline_action_code=101,
        decline_description="Expired card",
    ),
}


@dataclass(frozen=True)
class CardEvaluation:
    valid_format: bool
    approved: bool
    requires_3ds: bool
    acs_code: str | None
    action_code: int
    action_description: str
    masked_pan: str
    expiration_yyyymm: str
    payment_system: str
    error_code: str | None = None
    error_message: str | None = None


def normalize_pan(pan: str) -> str:
    return re.sub(r"[\s-]+", "", pan.strip())


def luhn_valid(digits: str) -> bool:
    if not digits.isdigit() or not (12 <= len(digits) <= 19):
        return False
    total = 0
    for idx, ch in enumerate(reversed(digits)):
        val = int(ch)
        if idx % 2 == 1:
            val *= 2
            if val > 9:
                val -= 9
        total += val
    return total % 10 == 0


def detect_payment_system(digits: str) -> str:
    if digits.startswith(("2200", "2201", "2202", "2203", "2204")):
        return "MIR"
    if digits.startswith("4"):
        return "VISA"
    if len(digits) >= 2 and 51 <= int(digits[:2]) <= 55:
        return "MASTERCARD"
    if len(digits) >= 4 and 2221 <= int(digits[:4]) <= 2720:
        return "MASTERCARD"
    return "OTHER"


def normalize_expiration(expiration: str) -> str | None:
    text = expiration.strip()
    if re.fullmatch(r"\d{6}", text):
        year, month = int(text[:4]), int(text[4:])
        if 1 <= month <= 12 and 2000 <= year <= 2099:
            return text
        return None
    match = re.fullmatch(r"(\d{2})\s*/?\s*(\d{2})", text)
    if match:
        month, yy = int(match.group(1)), int(match.group(2))
        if 1 <= month <= 12:
            return f"{2000 + yy}{month:02d}"
    return None


def is_card_expired(expiration_yyyymm: str, now: datetime | None = None) -> bool:
    dt = now or datetime.now(timezone.utc)
    year = int(expiration_yyyymm[:4])
    month = int(expiration_yyyymm[4:])
    return (year, month) < (dt.year, dt.month)


def evaluate_card(
    pan: str,
    expiration: str,
    cvc: str,
    amount: int,
    now: datetime | None = None,
) -> CardEvaluation:
    digits = normalize_pan(pan)
    if not luhn_valid(digits):
        return CardEvaluation(
            valid_format=False,
            approved=False,
            requires_3ds=False,
            acs_code=None,
            action_code=-1,
            action_description="Invalid card number",
            masked_pan="***",
            expiration_yyyymm="",
            payment_system="OTHER",
            error_code="1",
            error_message="Invalid card number",
        )

    exp_norm = normalize_expiration(expiration)
    if not exp_norm:
        return CardEvaluation(
            valid_format=False,
            approved=False,
            requires_3ds=False,
            acs_code=None,
            action_code=-1,
            action_description="Invalid card expiration date",
            masked_pan=mask_pan_value(digits),
            expiration_yyyymm="",
            payment_system=detect_payment_system(digits),
            error_code="1",
            error_message="Invalid card expiration date",
        )

    if not re.fullmatch(r"\d{3,4}", cvc.strip()):
        return CardEvaluation(
            valid_format=False,
            approved=False,
            requires_3ds=False,
            acs_code=None,
            action_code=-1,
            action_description="Invalid CVC",
            masked_pan=mask_pan_value(digits),
            expiration_yyyymm=exp_norm,
            payment_system=detect_payment_system(digits),
            error_code="5",
            error_message="Invalid CVC",
        )

    profile = PUBLIC_TEST_CARDS.get(digits)
    masked = mask_pan_value(digits)
    system = profile.payment_system if profile else detect_payment_system(digits)

    if profile and profile.decline_action_code is not None:
        return CardEvaluation(
            valid_format=True,
            approved=False,
            requires_3ds=profile.requires_3ds,
            acs_code=profile.acs_code if profile.requires_3ds else None,
            action_code=profile.decline_action_code,
            action_description=profile.decline_description,
            masked_pan=masked,
            expiration_yyyymm=exp_norm,
            payment_system=system,
        )

    if is_card_expired(exp_norm, now=now):
        return CardEvaluation(
            valid_format=True,
            approved=False,
            requires_3ds=False,
            acs_code=None,
            action_code=101,
            action_description="Expired card",
            masked_pan=masked,
            expiration_yyyymm=exp_norm,
            payment_system=system,
        )

    if profile and profile.fixed_balance is not None and amount > profile.fixed_balance:
        return CardEvaluation(
            valid_format=True,
            approved=False,
            requires_3ds=profile.requires_3ds,
            acs_code=profile.acs_code if profile.requires_3ds else None,
            action_code=116,
            action_description="Insufficient funds",
            masked_pan=masked,
            expiration_yyyymm=exp_norm,
            payment_system=system,
        )

    if profile and profile.requires_3ds:
        return CardEvaluation(
            valid_format=True,
            approved=True,
            requires_3ds=True,
            acs_code=profile.acs_code,
            action_code=0,
            action_description="Approved",
            masked_pan=masked,
            expiration_yyyymm=exp_norm,
            payment_system=system,
        )

    return CardEvaluation(
        valid_format=True,
        approved=True,
        requires_3ds=False,
        acs_code=None,
        action_code=0,
        action_description="Approved",
        masked_pan=masked,
        expiration_yyyymm=exp_norm,
        payment_system=system,
    )
