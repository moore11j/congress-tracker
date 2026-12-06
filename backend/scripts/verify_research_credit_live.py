"""Read-only live catalogue qualification; no DB connection, checkout or catalogue writes."""
import json
from app.services.research_credit_live import LiveStripe, live_configuration, verify_live_catalogue
from app.services.research_credits import CreditError


def main():
    try:
        result = verify_live_catalogue(LiveStripe(live_configuration()))
    except CreditError as exc:
        raise SystemExit(str(exc)) from None
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
