"""Quality rules of each entity. Schema rules are derived from the contracts."""

from __future__ import annotations

from lakehouse.governance.contracts import CONTRACTS, Contract
from lakehouse.quality.rules import (
    ForeignKey,
    Rule,
    RuleSet,
    Severity,
    UniqueKey,
    allowed,
    business,
    castable,
    null_monitor,
    required,
)

ORDER_STATUSES = ("created", "processing", "shipped", "delivered", "cancelled")
PAYMENT_STATUSES = ("completed", "failed")
PAYMENT_METHODS = ("card", "paypal", "bank_transfer", "cash_on_delivery")
CURRENCIES = ("EUR",)

_BUSINESS_RULES: dict[str, tuple[Rule, ...]] = {
    "customers": (
        business("email_format", r"NOT email RLIKE '^[^@ ]+@[^@ ]+[.][^@ ]+$'"),
        business("signup_not_in_future", "signup_date > current_date()"),
    ),
    "products": (business("unit_price_positive", "unit_price <= 0"),),
    "orders": (
        allowed("status", ORDER_STATUSES),
        allowed("currency", CURRENCIES),
        business("total_amount_not_negative", "total_amount < 0"),
        business("updated_after_order", "updated_at < order_ts", Severity.WARN),
    ),
    "order_items": (
        business("quantity_positive", "quantity <= 0"),
        business("unit_price_positive", "unit_price <= 0"),
    ),
    "payments": (
        allowed("status", PAYMENT_STATUSES),
        allowed("method", PAYMENT_METHODS),
        business("amount_positive", "amount <= 0"),
        business(
            "failed_has_reason", "status = 'failed' AND failure_reason IS NULL", Severity.WARN
        ),
    ),
}

_FOREIGN_KEYS: dict[str, tuple[ForeignKey, ...]] = {
    "orders": (ForeignKey("customer_id", "customers"),),
    "order_items": (ForeignKey("order_id", "orders"), ForeignKey("product_id", "products")),
    "payments": (ForeignKey("order_id", "orders"),),
}


def _contract_rules(contract: Contract) -> tuple[Rule, ...]:
    rules: list[Rule] = []
    for item in contract.fields:
        raw = f"_raw.{item.name}"
        if item.required:
            # Checked on the raw value, so that a wrong type is reported as such.
            rules.append(Rule(f"{item.name}_required", "required", f"{raw} IS NULL"))
        else:
            rules.append(null_monitor(item.name, raw))
        if item.type != "string":
            rules.append(castable(item.name, raw))
    return tuple(rules)


def batch_ruleset(entity: str) -> RuleSet:
    """Rules for a batch entity whose typed rows keep the originals in ``_raw``."""
    contract = CONTRACTS[entity]
    return RuleSet(
        entity=entity,
        rules=_contract_rules(contract) + _BUSINESS_RULES[entity],
        foreign_keys=_FOREIGN_KEYS.get(entity, ()),
        unique_key=UniqueKey(contract.primary_key, contract.latest_by),
        malformed="_corrupt_record IS NOT NULL",
    )


EVENT_TYPES = (
    "order_created",
    "order_updated",
    "order_cancelled",
    "payment_completed",
    "payment_failed",
)
_IS_CREATED = "event_type = 'order_created'"
_IS_PAYMENT = "event_type LIKE 'payment_%'"


def event_ruleset() -> RuleSet:
    """Rules for streaming events, after JSON parsing."""
    return RuleSet(
        entity="order_events",
        rules=(
            required("event_id"),
            required("event_type"),
            required("order_id"),
            Rule("event_time_required", "required", "event_time_raw IS NULL"),
            castable("event_time", "event_time_raw"),
            allowed("event_type", EVENT_TYPES),
            business("event_version_supported", "event_version IS NULL OR event_version <> 1"),
            business(
                "event_time_not_in_future", "event_time > ingested_at + INTERVAL 5 MINUTES"
            ),
            required("customer_id", when=_IS_CREATED),
            business(
                "order_items_valid",
                f"{_IS_CREATED} AND (items IS NULL OR size(items) = 0 OR exists(items, i -> "
                "i.order_item_id IS NULL OR i.product_id IS NULL OR i.quantity IS NULL "
                "OR i.quantity <= 0 OR i.unit_price IS NULL OR i.unit_price <= 0))",
            ),
            business(
                "total_amount_valid", f"{_IS_CREATED} AND (total_amount IS NULL OR total_amount < 0)"
            ),
            business(
                "new_status_allowed",
                "event_type = 'order_updated' AND (status IS NULL OR "
                "status NOT IN ('processing', 'shipped', 'delivered'))",
            ),
            required("payment_id", when=_IS_PAYMENT),
            business(
                "payment_amount_valid", f"{_IS_PAYMENT} AND (amount IS NULL OR amount <= 0)"
            ),
            Rule("event_id_not_seen_before", "duplicate", "already_seen"),
            Rule("late_event", "timeliness", "is_late", Severity.WARN),
        ),
        # A live order may refer to a customer that the next batch will bring.
        foreign_keys=(ForeignKey("customer_id", "customers", Severity.WARN),),
        unique_key=UniqueKey("event_id", "ingested_at"),
        malformed="is_malformed",
    )
