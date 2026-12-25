"""Application configuration loaded from YAML with environment overrides."""

from __future__ import annotations

import os
import re
from functools import reduce
from pathlib import Path
from typing import Any

import yaml

_ENV_PATTERN = re.compile(r"\$\{(\w+)(?::-([^}]*))?\}")
_DEFAULT_PATH = Path(__file__).resolve().parents[3] / "config" / "application.yaml"


class ConfigError(ValueError):
    """The configuration is missing a value or refers to an unset variable."""


def _expand(text: str) -> str:
    def replace(match: re.Match[str]) -> str:
        name, default = match.groups()
        value = os.environ.get(name) or default
        if value is None:
            raise ConfigError(f"Environment variable {name} is not set and has no default")
        return value

    return _ENV_PATTERN.sub(replace, text)


class Config:
    """Read-only access to nested settings by dotted path."""

    def __init__(self, values: dict[str, Any]) -> None:
        self._values = values

    @classmethod
    def load(cls, path: str | Path | None = None) -> Config:
        """Load the YAML file at ``path``, ``$LAKEHOUSE_CONFIG`` or the default."""
        source = Path(path or os.environ.get("LAKEHOUSE_CONFIG") or _DEFAULT_PATH)
        # Comments are dropped by parsing twice, so "${X}" in a comment is ignored.
        without_comments = yaml.safe_dump(
            yaml.safe_load(source.read_text(encoding="utf-8")), sort_keys=False
        )
        return cls(yaml.safe_load(_expand(without_comments)))

    def get(self, dotted_path: str) -> Any:
        """Return the value at ``dotted_path`` or raise :class:`ConfigError`."""
        try:
            return reduce(lambda node, key: node[key], dotted_path.split("."), self._values)
        except (KeyError, TypeError) as error:
            raise ConfigError(f"Missing configuration value: {dotted_path}") from error
