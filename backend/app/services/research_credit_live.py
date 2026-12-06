"""Explicit live billing boundary. No catalogue writes or implicit credential fallback."""
from dataclasses import dataclass, field
import os
import re

import requests
from sqlalchemy.engine import make_url

from app.services.research_credits import CreditError
from app.services.research_credit_checkout import API_VERSION


@dataclass(frozen=True)
class LiveConfiguration:
    key: str = field(repr=False)
    webhook_secret: str = field(repr=False)
    database_url: str = field(repr=False)
    account: str
    origin: str
    credit_price: str
    credit_product: str
    contracts: dict
    products: dict
    checkout_enabled: bool


def live_configuration():
    if (os.getenv("WALNUT_CREDITS_LIVE_ENABLED") != "1"
            or os.getenv("APP_ENV") != "production"
            or os.getenv("WALNUT_CREDITS_SANDBOX_ENABLED") == "1"):
        raise CreditError("Explicit, exclusive production credit configuration is required")
    def required(name, prefix):
        value = os.getenv("WALNUT_STRIPE_LIVE_" + name, "")
        if not re.fullmatch(prefix + r"[A-Za-z0-9_]+", value):
            raise CreditError("Invalid live billing configuration: " + name)
        return value
    account = required("ACCOUNT_ID", "acct_")
    key = os.getenv("WALNUT_STRIPE_LIVE_SECRET_KEY", "")
    # A separate restricted key is intentional: never reuse STRIPE_SECRET_KEY.
    if not key.startswith("rk_live_"):
        raise CreditError("A dedicated restricted live Stripe key is required")
    secret = required("WEBHOOK_SECRET", "whsec_")
    origin = os.getenv("WALNUT_CREDITS_LIVE_ORIGIN", "")
    if origin != "https://app.walnutmarkets.com":
        raise CreditError("Live credits require the approved Walnut frontend origin")
    database = os.getenv("WALNUT_CREDITS_LIVE_DATABASE_URL", "")
    if os.getenv("WALNUT_CREDITS_LIVE_USE_APP_DATABASE") == "1":
        if database:
            raise CreditError("Select exactly one explicit live database source")
        database = os.getenv("DATABASE_URL", "")
        if database.startswith("postgres://"):
            database = database.replace("postgres://", "postgresql+psycopg://", 1)
        elif database.startswith("postgresql://"):
            database = database.replace("postgresql://", "postgresql+psycopg://", 1)
    try:
        url = make_url(database)
    except Exception as exc:
        raise CreditError("Explicit live PostgreSQL configuration is required") from exc
    if (url.get_backend_name() != "postgresql" or not url.username or not url.password
            or not url.host or not url.database or url.host in {"localhost", "127.0.0.1", "::1"}
            or "sandbox" in url.database.lower()
            or url.host != os.getenv("WALNUT_CREDITS_LIVE_DATABASE_HOST")
            or url.database != os.getenv("WALNUT_CREDITS_LIVE_DATABASE_NAME")):
        raise CreditError("Live PostgreSQL destination does not match the explicit approval")
    contracts, products = {}, {}
    for tier in ("premium", "pro"):
        product = required(tier.upper() + "_PRODUCT_ID", "prod_")
        for interval, suffix in (("month", "MONTHLY"), ("year", "ANNUAL")):
            price = required(tier.upper() + "_" + suffix + "_PRICE_ID", "price_")
            if price in contracts:
                raise CreditError("Live subscription prices must be distinct")
            contracts[price] = (tier, interval)
            products[price] = product
    credit_price = required("CREDIT_PRICE_ID", "price_")
    if credit_price in contracts:
        raise CreditError("Credit and subscription prices must be distinct")
    return LiveConfiguration(key, secret, database, account, origin, credit_price,
        required("CREDIT_PRODUCT_ID", "prod_"), contracts, products,
        os.getenv("WALNUT_CREDITS_LIVE_CHECKOUT_ENABLED") == "1")


class LiveStripe:
    livemode = True

    def __init__(self, configuration):
        if not configuration.key.startswith("rk_live_"):
            raise CreditError("Restricted live credentials are required")
        self.configuration = configuration
        self.credit_product = configuration.credit_product
        self.contracts = configuration.contracts
        self.products = configuration.products
        self._account_verified = False

    def _request(self, method, path, data=None, *, idempotency=None):
        headers = {"Stripe-Version": API_VERSION}
        if idempotency:
            headers["Idempotency-Key"] = idempotency
        try:
            response = requests.request(method, "https://api.stripe.com/v1/" + path,
                auth=(self.configuration.key, ""), headers=headers, timeout=20,
                allow_redirects=False,
                **({"params": data or {}} if method == "GET" else {"data": data or {}}))
            if not 200 <= response.status_code < 300:
                raise CreditError(f"Stripe live request failed ({response.status_code})")
            result = response.json()
        except CreditError:
            raise
        except (requests.RequestException, ValueError) as exc:
            raise CreditError("Stripe live verification could not be completed") from exc
        if not isinstance(result, dict):
            raise CreditError("Unexpected Stripe response")
        return result

    def request(self, method, path, data=None, *, idempotency=None):
        readable = re.fullmatch(r"(?:prices|products|events|charges|invoices|subscriptions)/[A-Za-z0-9_]+|checkout/sessions/[A-Za-z0-9_]+", path)
        if not ((method == "GET" and readable) or (method == "POST" and path == "checkout/sessions")):
            raise CreditError("Operation is outside the live credit integration")
        if method == "POST" and not self.configuration.checkout_enabled:
            raise CreditError("Public credit purchases remain disabled")
        if not self._account_verified:
            if self._request("GET", "account").get("id") != self.configuration.account:
                raise CreditError("Stripe account does not match the configured account")
            self._account_verified = True
        result = self._request(method, path, data, idempotency=idempotency)
        if result.get("livemode") is not True:
            raise CreditError("Expected a live Stripe object")
        return result

    def verify_event(self, event):
        event_id = event.get("id", "")
        if not isinstance(event_id, str) or not re.fullmatch(r"evt_[A-Za-z0-9_]+", event_id):
            raise CreditError("Invalid Stripe event identity")
        if event.get("api_version") != API_VERSION:
            raise CreditError("Webhook snapshot API version does not match the configured contract")
        actual = self.request("GET", "events/" + event_id)
        if (actual.get("id") != event_id or actual.get("account")
                or actual.get("type") != event.get("type")
                or actual.get("data", {}).get("object", {}).get("id") != event.get("data", {}).get("object", {}).get("id")):
            raise CreditError("Webhook event does not belong to the configured account")
        # The signed endpoint snapshot uses the endpoint's pinned API version.
        # GET /events retains its original version, which may be older for existing subscribers.
        return event


def verify_live_catalogue(stripe):
    """Read-only preflight. Never creates or updates Stripe objects."""
    from app.services.research_credit_checkout import validate_price
    from app.services.research_credit_subscriptions import PLAN_AMOUNTS
    config = stripe.configuration
    price = stripe.request("GET", "prices/" + config.credit_price)
    validate_price(price, livemode=True, product_id=config.credit_product)
    if price.get("id") != config.credit_price:
        raise CreditError("Credit price identity mismatch")
    products = {config.credit_product, *config.products.values()}
    for product_id in sorted(products):
        product = stripe.request("GET", "products/" + product_id)
        if product.get("id") != product_id or product.get("active") is not True:
            raise CreditError("Expected an active configured product")
    for price_id, (tier, interval) in config.contracts.items():
        price = stripe.request("GET", "prices/" + price_id)
        if (price.get("id") != price_id or price.get("active") is not True
                or price.get("product") != config.products[price_id]
                or price.get("currency") != "usd" or type(price.get("unit_amount")) is not int
                or price["unit_amount"] != PLAN_AMOUNTS[tier, interval]
                or price.get("type") != "recurring" or price.get("billing_scheme") != "per_unit"
                or price.get("transform_quantity") or price.get("recurring", {}).get("interval") != interval
                or price.get("recurring", {}).get("interval_count") != 1):
            raise CreditError("Existing subscription price does not match the approved contract")
    return {"account": config.account, "livemode": True, "currency": "usd",
            "credit_price": config.credit_price, "credit_unit_amount": 2,
            "subscription_prices": sorted(config.contracts), "checkout_enabled": config.checkout_enabled}
