"""
Dynamic operator argument override decorators.

Provides a decorator framework for injecting runtime values into
Airflow operator arguments from multiple sources:
  - Airflow Variables
  - Airflow DAG run configuration
  - XCom values from upstream tasks
  - Custom callable functions
  - Literal values

This allows operators to be defined with static defaults but have
their arguments dynamically overridden at DAG parse time or execution
time based on environment, Variables, or upstream task outputs.

Example usage in a DAG:
    OverrideArgs(
        schema=From.f(partial(get_schema, "schema")),
        database=From.f(partial(get_database, "database"))
    )(CreateSchemaSnowflakeOperator)(
        task_id="create_schema"
    )
"""
from copy import copy
from functools import wraps, partial
from typing import Any, Callable, Optional


class From:
    """Value source specification for dynamic arguments."""

    class Variable:
        """Pull value from an Airflow Variable."""
        def __init__(self, var_name: str, default: Any = None):
            self.var_name = var_name
            self.default = default

        def resolve(self, context):
            from airflow.models import Variable as AirflowVariable
            return AirflowVariable.get(self.var_name, default_var=self.default)

    class Conf:
        """Pull value from DAG run configuration."""
        def __init__(self, key: str, default: Any = None):
            self.key = key
            self.default = default

        def resolve(self, context):
            return context.get("dag_run", {}).conf.get(self.key, self.default)

    class XCom:
        """Pull value from an upstream task's XCom."""
        def __init__(self, task_id: str, key: str = "return_value"):
            self.task_id = task_id
            self.key = key

        def resolve(self, context):
            return context["ti"].xcom_pull(task_ids=self.task_id, key=self.key)

    class Func:
        """Resolve value by calling a function with the Airflow context."""
        def __init__(self, func: Callable):
            self.func = func

        def resolve(self, context):
            return self.func(**context)

    @staticmethod
    def v(var_name: str, default=None):
        """Shorthand for From.Variable."""
        return From.Variable(var_name, default)

    @staticmethod
    def f(func: Callable):
        """Shorthand for From.Func."""
        return From.Func(func)

    @staticmethod
    def c(key: str, default=None):
        """Shorthand for From.Conf."""
        return From.Conf(key, default)

    @staticmethod
    def x(task_id: str, key: str = "return_value"):
        """Shorthand for From.XCom."""
        return From.XCom(task_id, key)


class OverrideArgs:
    """Decorator that injects dynamic values into operator __init__ at execution time.

    Usage:
        OverrideArgs(
            schema=From.v("DELIVERY_SCHEMA", "default_schema"),
            database=From.f(my_func)
        )(SomeOperator)(
            task_id="my_task",
            other_arg="static_value"
        )

    The decorated operator's pre_execute resolves all From sources
    and sets the corresponding attributes before execute() runs.
    """

    def __init__(self, **overrides):
        self.overrides = overrides

    def __call__(self, operator_class):
        overrides = self.overrides

        def wrapper(*args, **kwargs):
            instance = operator_class(*args, **kwargs)
            original_pre_execute = getattr(instance, "pre_execute", None)

            def enhanced_pre_execute(context):
                for attr, source in overrides.items():
                    if hasattr(source, "resolve"):
                        value = source.resolve(context)
                    else:
                        value = source
                    setattr(instance, attr, value)

                if original_pre_execute:
                    original_pre_execute(context)

            instance.pre_execute = enhanced_pre_execute
            return instance

        return wrapper
