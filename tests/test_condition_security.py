"""Tests for condition step security."""

import logging

import pytest

from taskiq_flow.steps.condition import MAX_CONDITION_LENGTH, ConditionStep


def test_safe_condition_evaluation() -> None:
    """Test that safe conditions work correctly."""
    step = ConditionStep(condition="", task=None)  # Dummy values for testing

    # Test basic comparisons
    assert step._eval_condition("value > 5", 10) is True
    assert step._eval_condition("value < 5", 10) is False
    assert step._eval_condition("value == 5", 5) is True

    # Test safe function calls
    assert step._eval_condition("len(value) > 2", [1, 2, 3]) is True
    assert step._eval_condition("bool(value)", 0) is False
    assert step._eval_condition("str(value) == 'test'", "test") is True


def test_unsafe_condition_evaluation() -> None:
    """Test that unsafe expressions are rejected."""
    step = ConditionStep(condition="", task=None)  # Dummy values for testing

    # Test dangerous expressions are rejected
    assert step._eval_condition("__import__('os').system('echo test')", None) is False
    assert step._eval_condition("exec('print(1)')", None) is False
    assert step._eval_condition("eval('1+1')", None) is False

    # Test unsupported operations are rejected
    assert step._eval_condition("value.__class__", None) is False
    assert step._eval_condition("globals()", None) is False

    # Test multiple variables are rejected
    assert step._eval_condition("x + y", {"x": 1, "y": 2}) is False


def test_condition_edge_cases() -> None:
    """Test edge cases in condition evaluation."""
    step = ConditionStep(condition="", task=None)  # Dummy values for testing

    # Test malformed expressions
    assert step._eval_condition("not valid syntax", None) is False
    assert step._eval_condition("", None) is False

    # Test with None value
    assert step._eval_condition("value is None", None) is True
    assert step._eval_condition("value is not None", 5) is True


def test_condition_with_complex_values() -> None:
    """Test conditions with complex data structures."""
    step = ConditionStep(condition="", task=None)  # Dummy values for testing

    # Test with dictionaries
    data = {"count": 5, "active": True}
    assert step._eval_condition("value['count'] > 3", data) is True
    assert step._eval_condition("value.get('active', False)", data) is True

    # Test with nested access (should fail safely)
    assert step._eval_condition("value['missing']", {}) is False


# --- P1: bounded and observable condition evaluation -------------------------


def test_overlong_condition_rejected(caplog: pytest.LogCaptureFixture) -> None:
    """Expressions longer than MAX_CONDITION_LENGTH are refused before parsing."""
    step = ConditionStep(condition="", task=None)
    expression = "value == 1 or " * (MAX_CONDITION_LENGTH // 10) + "True"

    with caplog.at_level(logging.WARNING, logger="taskiq_flow.steps.condition"):
        assert step._eval_condition(expression, 1) is False

    assert "max" in caplog.text


def test_rejected_condition_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """A refused construct is reported instead of silently returning False."""
    step = ConditionStep(condition="", task=None)

    with caplog.at_level(logging.WARNING, logger="taskiq_flow.steps.condition"):
        assert step._eval_condition("value ** 2 > 2", 5) is False

    assert "rejected" in caplog.text
    assert "BinOp" in caplog.text or "Pow" in caplog.text


def test_condition_error_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """Syntax or runtime errors are logged and still evaluate to False."""
    step = ConditionStep(condition="", task=None)

    with caplog.at_level(logging.WARNING, logger="taskiq_flow.steps.condition"):
        assert step._eval_condition("value >", 1) is False

    assert "SyntaxError" in caplog.text


@pytest.mark.parametrize(
    ("expression", "value", "expected"),
    [
        ("value > 2", 5, True),
        ("value + 1 > 2", 5, True),
        ('"a" in value', ["a"], True),
        ('value["k"] == 1', {"k": 1}, True),
        ("len(value) > 1", [1, 2], True),
        ("9**9**9", 0, False),
    ],
)
def test_expected_results(expression: str, value: object, expected: bool) -> None:
    """Previously supported expressions keep their result; + and in now work."""
    step = ConditionStep(condition="", task=None)
    assert step._eval_condition(expression, value) is expected


@pytest.mark.parametrize(
    ("expression", "value", "expected"),
    [
        ("value - 1 == 4", 5, True),
        ("value * 2 == 10", 5, True),
        ("value / 2 == 2.5", 5, True),
        ("value % 2 == 1", 5, True),
        ("-value < 0", 5, True),
        ('"x" not in value', ["a"], True),
        ('value["n"] + 1 > 1', {"n": 1}, True),
    ],
)
def test_arithmetic_and_membership_operators(
    expression: str,
    value: object,
    expected: bool,
) -> None:
    """Arithmetic (+ - * / %), unary minus and in / not in are supported."""
    step = ConditionStep(condition="", task=None)
    assert step._eval_condition(expression, value) is expected


@pytest.mark.parametrize(
    "expression",
    [
        "len('a' * 100000) > 0",
        "len(str(value) * 3 * 3) > 0",
        "value ** 2 > 0",
        "2 ** 2 ** 2 ** 2 > 0",
    ],
)
def test_unbounded_computations_rejected(expression: str) -> None:
    """Power and large or chained multiplications are refused (resource guard)."""
    step = ConditionStep(condition="", task=None)
    assert step._eval_condition(expression, 5) is False
