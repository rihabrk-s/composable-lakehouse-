"""Data contracts: the versioned schema each source must respect."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass


class SchemaValidationError(ValueError):
    """A source file lacks columns that its contract requires."""


@dataclass(frozen=True)
class Field:
    """One column of a contract. ``type`` is a Spark SQL type name."""

    name: str
    type: str
    required: bool = True
    default: str | None = None  # replaces a missing value of an optional field


@dataclass(frozen=True)
class SchemaCheck:
    """Difference between the columns received and the contract."""

    missing: tuple[str, ...]
    unexpected: tuple[str, ...]


@dataclass(frozen=True)
class Contract:
    """Schema of one entity."""

    entity: str
    version: int
    primary_key: str
    latest_by: str  # among duplicates, the row with the highest value wins
    fields: tuple[Field, ...]

    @property
    def columns(self) -> tuple[str, ...]:
        """Column names in contract order."""
        return tuple(field.name for field in self.fields)

    def check_columns(self, received: Iterable[str]) -> SchemaCheck:
        """Compare ``received`` with the contract.

        Missing columns are an error, because every row would be invalid. New
        columns are additive evolution: Bronze keeps them and Silver ignores
        them until the contract is updated.
        """
        names = list(received)
        check = SchemaCheck(
            missing=tuple(c for c in self.columns if c not in names),
            unexpected=tuple(c for c in names if c not in self.columns),
        )
        if check.missing:
            raise SchemaValidationError(
                f"{self.entity}: missing columns {list(check.missing)} (contract v{self.version})"
            )
        return check


CONTRACTS: dict[str, Contract] = {
    contract.entity: contract
    for contract in (
        Contract(
            "customers",
            1,
            "customer_id",
            "updated_at",
            (
                Field("customer_id", "string"),
                Field("first_name", "string", required=False),
                Field("last_name", "string", required=False),
                Field("email", "string"),
                Field("country", "string", required=False, default="unknown"),
                Field("city", "string", required=False, default="unknown"),
                Field("segment", "string", required=False, default="unknown"),
                Field("signup_date", "date"),
                Field("updated_at", "timestamp"),
            ),
        ),
        Contract(
            "products",
            1,
            "product_id",
            "updated_at",
            (
                Field("product_id", "string"),
                Field("name", "string"),
                Field("category", "string"),
                Field("brand", "string", required=False, default="unknown"),
                Field("unit_price", "decimal(12,2)"),
                Field("is_active", "boolean"),
                Field("updated_at", "timestamp"),
            ),
        ),
        Contract(
            "orders",
            1,
            "order_id",
            "updated_at",
            (
                Field("order_id", "string"),
                Field("customer_id", "string"),
                Field("order_ts", "timestamp"),
                Field("status", "string"),
                Field("currency", "string"),
                Field("channel", "string", required=False, default="unknown"),
                Field("total_amount", "decimal(12,2)"),
                Field("updated_at", "timestamp"),
            ),
        ),
        Contract(
            "order_items",
            1,
            "order_item_id",
            "order_item_id",
            (
                Field("order_item_id", "string"),
                Field("order_id", "string"),
                Field("product_id", "string"),
                Field("quantity", "int"),
                Field("unit_price", "decimal(12,2)"),
            ),
        ),
        Contract(
            "payments",
            1,
            "payment_id",
            "payment_ts",
            (
                Field("payment_id", "string"),
                Field("order_id", "string"),
                Field("payment_ts", "timestamp"),
                Field("method", "string"),
                Field("amount", "decimal(12,2)"),
                Field("status", "string"),
                Field("failure_reason", "string", required=False),
            ),
        ),
    )
}
