"""Read-only live credential probe with stdin input and a non-secret receipt.

Never connects to a database, creates Checkout, or mutates a Stripe resource.
"""
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import sys

from app.services.research_credit_live import LiveConfiguration, LiveStripe, verify_live_catalogue
from app.services.research_credits import CreditError


def check_key(key):
    if not key.startswith("rk_live_") or any(c.isspace() for c in key):
        raise CreditError("A restricted live key is required")
    manifest = Path(__file__).resolve().parents[1] / "config/research-credits.live.env.example"
    values = dict(line.split("=", 1) for line in manifest.read_text().splitlines()
                  if line and not line.startswith("#") and "=" in line)
    contracts, products = {}, {}
    for tier in ("premium", "pro"):
        for interval, suffix in (("month", "MONTHLY"), ("year", "ANNUAL")):
            price = values[f"WALNUT_STRIPE_LIVE_{tier.upper()}_{suffix}_PRICE_ID"]
            contracts[price] = tier, interval
            products[price] = values[f"WALNUT_STRIPE_LIVE_{tier.upper()}_PRODUCT_ID"]
    configuration = LiveConfiguration(key, "", "", values["WALNUT_STRIPE_LIVE_ACCOUNT_ID"],
        values["WALNUT_CREDITS_LIVE_ORIGIN"], values["WALNUT_STRIPE_LIVE_CREDIT_PRICE_ID"],
        values["WALNUT_STRIPE_LIVE_CREDIT_PRODUCT_ID"], contracts, products, False)
    stripe = LiveStripe(configuration)
    result = verify_live_catalogue(stripe)
    permissions = {}
    # Empty or one-row lists prove read access; returned customer/payment data is never emitted or saved.
    for resource in ("checkout/sessions", "events", "charges", "invoices", "subscriptions"):
        try:
            response = stripe._request("GET", resource, {"limit": 1})
            if response.get("object") != "list" or not isinstance(response.get("data"), list):
                raise CreditError("Unexpected permission probe response")
            if any(row.get("livemode") is not True for row in response["data"]):
                raise CreditError("Permission probe returned an unexpected event mode")
            permissions[resource] = "read_verified"
        except CreditError as exc:
            permissions[resource] = str(exc)
    return {**result, "checked_at": datetime.now(timezone.utc).isoformat(),
        "read_permissions":permissions,
        "read_permissions_passed":all(value == "read_verified" for value in permissions.values()),
        "checkout_write":"not_exercised_no_live_session_created",
        "webhook_delivery":"not_verified", "database_access":False, "mutations":0}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--receipt", type=Path, required=True)
    args = parser.parse_args()
    key = sys.stdin.readline().strip()
    try:
        result = check_key(key)
    except CreditError as exc:
        result = {"status":"verification_failed", "reason":str(exc), "mutations":0}
    except Exception:
        result = {"status":"verification_failed", "reason":"Unexpected verification failure; details suppressed", "mutations":0}
    finally:
        key = None
    args.receipt.parent.mkdir(parents=True, exist_ok=True)
    args.receipt.write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))
    return 0 if result.get("read_permissions_passed") else 1


if __name__ == "__main__":
    raise SystemExit(main())
