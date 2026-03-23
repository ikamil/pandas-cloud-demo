"""
Snowflake CREATE statement strategy enum.

Controls whether CREATE statements use OR REPLACE, IF NOT EXISTS, or both.
"""
from enum import Enum


class CreateStrategy(Enum):
    CREATE_OR_REPLACE = ("OR REPLACE", "")
    CREATE_IF_NOT_EXISTS = ("", "IF NOT EXISTS")
    CREATE = ("", "")

    def __init__(self, or_replace, if_not_exists):
        self.or_replace = bool(or_replace)
        self.if_not_exists = bool(if_not_exists)
