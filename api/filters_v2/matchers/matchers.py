from abc import ABC, abstractmethod
from re import escape

from config_access import config
from filters_v2.matchers.base_matchers import BaseMatchers
from filters_v2.matchers.mongo_matchers import MongoMatchers


class BaseMatcher(ABC):
    def __init__(self):
        self.matcher_engine: BaseMatchers = {
            "arango": MongoMatchers,
            "mongo": MongoMatchers,
        }.get(config["DB_ENGINE"])()  # type: ignore

    @abstractmethod
    def match(self, key: str | list[str], value, **kwargs) -> dict | str | list | None:
        pass


class ExactMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if (
            isinstance(key, str)
            and isinstance(value, (str, int, float, bool, list))
            and kwargs.get("match_exact", False)
        ):
            return self.matcher_engine.exact(
                key,
                value,
                kwargs.get("is_datetime_value", False),
                kwargs.get("aggregation", ""),
                kwargs.get("inner_exact_matches", {}),
                match_not=bool(kwargs.get("match_not", False)),
            )


class ContainsMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if isinstance(key, str) and (
            not kwargs.get("match_exact", False)
            and not kwargs.get("match_not", False)
            and not kwargs.get("regex", False)
        ):
            value = escape(value.strip())
            value = value.replace("\\*", ".*").replace("\\^", "^").replace("\\$", "$")
            return self.matcher_engine.contains(
                key, value, kwargs.get("inner_exact_matches", {})
            )


class ContainsNotMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if isinstance(key, str) and (
            not kwargs.get("match_exact", False)
            and kwargs.get("match_not", False)
            and not kwargs.get("regex", False)
        ):
            value = escape(value.strip())
            value = value.replace("\\*", ".*").replace("\\^", "^").replace("\\$", "$")
            return self.matcher_engine.contains_not(
                key, value, kwargs.get("inner_exact_matches", {})
            )


class RegexMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if isinstance(key, str) and (
            not kwargs.get("match_exact", False) and kwargs.get("regex", False)
        ):
            return self.matcher_engine.regex(
                key,
                value,
                kwargs.get("inner_exact_matches", {}),
                kwargs.get("regex_options", ""),
            )


class MinMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if (
            isinstance(key, str)
            and isinstance(value, dict)
            and value.get("min")
            and not value.get("max")
            and not value.get("included")
        ):
            return self.matcher_engine.min(
                key,
                value["min"],
                kwargs.get("is_datetime_value", False),
                kwargs.get("aggregation", ""),
            )


class MaxMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if (
            isinstance(key, str)
            and isinstance(value, dict)
            and not value.get("min")
            and value.get("max")
            and not value.get("included")
        ):
            return self.matcher_engine.max(
                key,
                value["max"],
                kwargs.get("is_datetime_value", False),
                kwargs.get("aggregation", ""),
            )


class MinIncludedMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if (
            isinstance(key, str)
            and isinstance(value, dict)
            and value.get("min")
            and not value.get("max")
            and value.get("included")
        ):
            return self.matcher_engine.min_included(
                key,
                value["min"],
                kwargs.get("is_datetime_value", False),
                kwargs.get("aggregation", ""),
            )


class MaxIncludedMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if (
            isinstance(key, str)
            and isinstance(value, dict)
            and not value.get("min")
            and value.get("max")
            and value.get("included")
        ):
            return self.matcher_engine.max_included(
                key,
                value["max"],
                kwargs.get("is_datetime_value", False),
                kwargs.get("aggregation", ""),
            )


class InBetweenMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if (
            isinstance(key, str)
            and isinstance(value, dict)
            and value.get("min")
            and value.get("max")
        ):
            return self.matcher_engine.in_between(
                key,
                value["min"],
                value["max"],
                kwargs.get("is_datetime_value", False),
                kwargs.get("aggregation", ""),
            )


class AnyMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **kwargs):
        if isinstance(key, str) and value == "*":
            return self.matcher_engine.any(key, kwargs.get("inner_exact_matches", {}))


class NoneMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **_):
        if isinstance(key, str) and value == "":
            return self.matcher_engine.none(key)


class GeoMatcher(BaseMatcher):
    def __init__(self):
        super().__init__()

    def match(self, key, value, **_):
        if isinstance(key, str) and isinstance(value, dict):
            return self.matcher_engine.geo(key, value)
