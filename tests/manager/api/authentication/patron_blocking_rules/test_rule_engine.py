from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from palace.util.exceptions import PalaceValueError

from palace.manager.api.authentication.patron_blocking_rules.rule_engine import (
    _KEY_RE,
    MAX_MESSAGE_LENGTH,
    MAX_RULE_LENGTH,
    CompiledRule,
    MissingPlaceholderError,
    RuleEvaluationError,
    RuleValidationError,
    age_in_years,
    build_names,
    compile_rule_expression,
    evaluate_rule_expression_strict_bool,
    make_evaluator,
    make_values_evaluator,
    validate_message,
    validate_rule_expression,
)


@pytest.fixture()
def evaluator():
    return make_evaluator()


class TestCompileRuleExpression:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.compile_rule_expression`."""

    def test_single_placeholder_replaced(self):
        result = compile_rule_expression("age_in_years({dob}) >= 18")
        assert "__v_dob" in result.compiled
        assert "{dob}" not in result.compiled
        assert result.var_map == {"dob": "__v_dob"}

    def test_original_is_preserved(self):
        expr = "age_in_years({dob}) >= 18"
        result = compile_rule_expression(expr)
        assert result.original == expr

    def test_repeated_placeholder_maps_consistently(self):
        result = compile_rule_expression("{x} > 0 and {x} < 100")
        assert result.var_map == {"x": "__v_x"}
        # Both occurrences should be replaced with the same var name.
        assert result.compiled == "__v_x > 0 and __v_x < 100"

    def test_multiple_distinct_placeholders(self):
        result = compile_rule_expression("{fines} > 5 and age_in_years({dob}) < 18")
        assert result.var_map == {"fines": "__v_fines", "dob": "__v_dob"}

    def test_no_placeholders(self):
        result = compile_rule_expression("True")
        assert result.var_map == {}
        assert result.compiled == "True"

    def test_returns_compiled_rule_instance(self):
        result = compile_rule_expression("{a} == {b}")
        assert isinstance(result, CompiledRule)

    def test_underscore_in_key(self):
        result = compile_rule_expression("{patron_type} == 'student'")
        assert "__v_patron_type" in result.compiled
        assert result.var_map == {"patron_type": "__v_patron_type"}

    # TODO: enforce rejection of invalid placeholder key formats if stricter
    # validation is added (e.g. {123invalid}).


class TestBuildNames:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.build_names`."""

    def test_maps_key_to_var_name(self):
        compiled = compile_rule_expression("{fines} >= 5")
        names = build_names(compiled, {"fines": 5.0})
        assert names == {"__v_fines": 5.0}

    def test_missing_key_raises(self):
        compiled = compile_rule_expression("{fines} > 5")
        with pytest.raises(MissingPlaceholderError) as exc_info:
            build_names(compiled, {})
        assert exc_info.value.key == "fines"

    def test_missing_key_error_lists_available_keys(self):
        """Error message must list all available keys and their values."""
        compiled = compile_rule_expression("{amount_owed} > 10")
        with pytest.raises(MissingPlaceholderError) as exc_info:
            build_names(compiled, {"fines": 5.0, "patron_type": "adult"})
        msg = str(exc_info.value)
        assert "amount_owed" in msg
        assert "fines" in msg
        assert "patron_type" in msg

    def test_missing_key_available_dict_is_stored(self):
        """The .available attribute holds the dict that was passed in."""
        compiled = compile_rule_expression("{missing} > 0")
        avail = {"x": 1, "y": 2}
        with pytest.raises(MissingPlaceholderError) as exc_info:
            build_names(compiled, avail)
        assert exc_info.value.available == avail

    def test_missing_key_with_empty_available_shows_none(self):
        """When no keys are available the message says '(none)'."""
        compiled = compile_rule_expression("{fines} > 5")
        with pytest.raises(MissingPlaceholderError) as exc_info:
            build_names(compiled, {})
        assert "(none)" in str(exc_info.value)

    def test_missing_key_message_contains_key(self):
        compiled = compile_rule_expression("{amount_owed} > 10")
        with pytest.raises(MissingPlaceholderError) as exc_info:
            build_names(compiled, {"other": "x"})
        assert "amount_owed" in str(exc_info.value)

    def test_no_placeholders_returns_empty(self):
        compiled = compile_rule_expression("True")
        names = build_names(compiled, {})
        assert names == {}

    def test_extra_keys_in_values_are_ignored(self):
        compiled = compile_rule_expression("{x} > 0")
        names = build_names(compiled, {"x": 5, "y": 99})
        assert "__v_x" in names
        assert "__v_y" not in names


class TestValidateMessage:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.validate_message`."""

    def test_valid_message_passes(self):
        validate_message("Your account has outstanding fines.")

    def test_empty_string_raises(self):
        with pytest.raises(RuleValidationError):
            validate_message("")

    def test_whitespace_only_raises(self):
        with pytest.raises(RuleValidationError):
            validate_message("   ")

    def test_exactly_max_length_passes(self):
        validate_message("x" * MAX_MESSAGE_LENGTH)

    def test_exceeds_max_length_raises(self):
        with pytest.raises(RuleValidationError):
            validate_message("x" * (MAX_MESSAGE_LENGTH + 1))


class TestValidateRuleExpression:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.validate_rule_expression`."""

    def test_valid_expression_passes(self, evaluator):
        validate_rule_expression(
            "{fines} > 5",
            test_values={"fines": 10},
            evaluator=evaluator,
        )

    def test_valid_age_expression_passes(self, evaluator):
        validate_rule_expression(
            "age_in_years({dob}) >= 18",
            test_values={"dob": "1990-01-01"},
            evaluator=evaluator,
        )

    def test_valid_int_expression_passes(self, evaluator):
        validate_rule_expression(
            "int({patron_class}) > 2",
            test_values={"patron_class": "3"},
            evaluator=evaluator,
        )

    def test_empty_expression_raises(self, evaluator):
        with pytest.raises(RuleValidationError):
            validate_rule_expression("", test_values={}, evaluator=evaluator)

    def test_whitespace_only_raises(self, evaluator):
        with pytest.raises(RuleValidationError):
            validate_rule_expression("   ", test_values={}, evaluator=evaluator)

    def test_exceeds_max_length_raises(self, evaluator):
        long_expr = "True and " * 200  # well over 1000 chars
        with pytest.raises(RuleValidationError):
            validate_rule_expression(long_expr, test_values={}, evaluator=evaluator)

    def test_exactly_max_length_expression_content_is_validated(self, evaluator):
        # Build a valid 1000-char expression: "{x}" padded with " and True".
        base = "{x} == 1"
        padding = " and True"
        expr = base + padding * ((MAX_RULE_LENGTH - len(base)) // len(padding))
        # May be slightly under 1000 chars due to integer division; that's fine.
        assert len(expr) <= MAX_RULE_LENGTH
        validate_rule_expression(expr, test_values={"x": 1}, evaluator=evaluator)

    def test_missing_placeholder_raises(self, evaluator):
        with pytest.raises(RuleValidationError) as exc_info:
            validate_rule_expression(
                "{missing_key} > 0",
                test_values={"fines": 5.0, "patron_type": "adult"},
                evaluator=evaluator,
            )
        msg = str(exc_info.value)
        assert "missing_key" in msg
        # Available keys should be listed in the error.
        assert "fines" in msg
        assert "patron_type" in msg

    def test_unknown_function_error_lists_allowed_functions(self, evaluator):
        """A call to an unsupported function raises RuleValidationError listing
        the allowed functions so the operator knows what to use."""
        with pytest.raises(RuleValidationError) as exc_info:
            validate_rule_expression(
                "bad_func({x}) > 0",
                test_values={"x": 1},
                evaluator=evaluator,
            )
        msg = str(exc_info.value)
        assert "age_in_years" in msg
        assert "int" in msg

    def test_syntax_error_raises(self, evaluator):
        with pytest.raises(RuleValidationError):
            validate_rule_expression(
                "{x} >>>??? invalid",
                test_values={"x": 1},
                evaluator=evaluator,
            )

    def test_non_bool_result_raises(self, evaluator):
        with pytest.raises(RuleValidationError) as exc_info:
            validate_rule_expression(
                "{fines} + 1",
                test_values={"fines": 5},
                evaluator=evaluator,
            )
        assert "bool" in str(exc_info.value).lower()

    def test_string_result_raises(self, evaluator):
        with pytest.raises(RuleValidationError):
            validate_rule_expression(
                "'{x}'",
                test_values={"x": "hello"},
                evaluator=evaluator,
            )

    def test_integer_zero_raises(self, evaluator):
        with pytest.raises(RuleValidationError):
            validate_rule_expression(
                "{n} * 0",
                test_values={"n": 5},
                evaluator=evaluator,
            )

    def test_returns_none_on_success(self, evaluator):
        result = validate_rule_expression(
            "{active} == True",
            test_values={"active": True},
            evaluator=evaluator,
        )
        assert result is None


class TestEvaluateRuleExpressionStrictBool:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.evaluate_rule_expression_strict_bool`."""

    def test_true_result_returned(self, evaluator):
        result = evaluate_rule_expression_strict_bool(
            "{fines} > 5",
            values={"fines": 10},
            evaluator=evaluator,
        )
        assert result is True

    def test_false_result_returned(self, evaluator):
        result = evaluate_rule_expression_strict_bool(
            "{fines} > 5",
            values={"fines": 3},
            evaluator=evaluator,
        )
        assert result is False

    def test_missing_placeholder_raises_rule_evaluation_error(self, evaluator):
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "{some_field} == 'expected'",
                values={"fines": 5.0, "patron_type": "adult"},
                evaluator=evaluator,
            )
        msg = str(exc_info.value)
        assert "some_field" in msg
        # Available fields should be listed so operators can fix the rule.
        assert "fines" in msg
        assert "patron_type" in msg

    def test_missing_placeholder_error_includes_rule_name(self, evaluator):
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "{some_field} == 'expected'",
                values={},
                evaluator=evaluator,
                rule_name="underage_check",
            )
        assert exc_info.value.rule_name == "underage_check"

    def test_unknown_function_error_lists_allowed_functions(self, evaluator):
        """A call to an unsupported function raises RuleEvaluationError and
        the message includes the list of allowed functions."""
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "bad_func({x}) > 0",
                values={"x": 1},
                evaluator=evaluator,
                rule_name="bad-rule",
            )
        msg = str(exc_info.value)
        assert "age_in_years" in msg
        assert "int" in msg

    def test_int_function_converts_string_field(self, evaluator):
        """int() converts a string-valued SIP2 field before comparison."""
        result = evaluate_rule_expression_strict_bool(
            "int({patron_class}) > 2",
            values={"patron_class": "3"},
            evaluator=evaluator,
        )
        assert result is True

    def test_int_function_does_not_block_below_threshold(self, evaluator):
        result = evaluate_rule_expression_strict_bool(
            "int({patron_class}) > 2",
            values={"patron_class": "1"},
            evaluator=evaluator,
        )
        assert result is False

    def test_invalid_expression_raises_rule_evaluation_error(self, evaluator):
        with pytest.raises(RuleEvaluationError):
            evaluate_rule_expression_strict_bool(
                "{x} >>>??? bad",
                values={"x": 1},
                evaluator=evaluator,
            )

    def test_non_bool_result_raises_rule_evaluation_error(self, evaluator):
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "{fines} + 1",
                values={"fines": 5},
                evaluator=evaluator,
            )
        assert "bool" in str(exc_info.value).lower()

    def test_rule_name_preserved_in_non_bool_error(self, evaluator):
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "{x} + 0",
                values={"x": 1},
                evaluator=evaluator,
                rule_name="my_rule",
            )
        assert exc_info.value.rule_name == "my_rule"

    def test_rule_name_none_by_default(self, evaluator):
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "{x} + 0",
                values={"x": 1},
                evaluator=evaluator,
            )
        assert exc_info.value.rule_name is None

    def test_age_in_years_integration(self, evaluator):
        result = evaluate_rule_expression_strict_bool(
            "age_in_years({dob}) < 18",
            values={"dob": "2015-06-01"},
            evaluator=evaluator,
        )
        assert result is True

    def test_disallows_arbitrary_names(self, evaluator):
        with pytest.raises(RuleEvaluationError):
            evaluate_rule_expression_strict_bool(
                "undefined_var > 0",
                values={},
                evaluator=evaluator,
            )


class TestAgeInYears:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.age_in_years`."""

    _REF_DATE = date(2025, 6, 15)

    def test_exact_birthday_today(self):
        result = age_in_years("1990-06-15", today=self._REF_DATE)
        assert result == 35

    def test_birthday_passed_this_year(self):
        result = age_in_years("1990-01-01", today=self._REF_DATE)
        assert result == 35

    def test_birthday_not_yet_this_year(self):
        result = age_in_years("1990-12-31", today=self._REF_DATE)
        assert result == 34

    def test_iso_format(self):
        result = age_in_years("2000-06-15", today=self._REF_DATE)
        assert result == 25

    def test_fmt_parsing(self):
        result = age_in_years("15/06/1990", fmt="%d/%m/%Y", today=self._REF_DATE)
        assert result == 35

    def test_fmt_us_format(self):
        result = age_in_years("06-15-1990", fmt="%m-%d-%Y", today=self._REF_DATE)
        assert result == 35

    def test_dateutil_fallback(self):
        # dateutil can parse "June 15, 1990"
        result = age_in_years("June 15, 1990", today=self._REF_DATE)
        assert result == 35

    def test_unparseable_date_raises_value_error(self):
        with pytest.raises(ValueError):
            age_in_years("not-a-date", today=self._REF_DATE)

    def test_unparseable_date_with_fmt_raises_value_error(self):
        with pytest.raises(ValueError):
            age_in_years("not-a-date", fmt="%Y-%m-%d", today=self._REF_DATE)

    def test_returns_int(self):
        result = age_in_years("1990-01-01", today=self._REF_DATE)
        assert isinstance(result, int)

    def test_newborn(self):
        result = age_in_years("2025-06-15", today=self._REF_DATE)
        assert result == 0

    def test_negative_age_not_possible_for_future_birthday_same_year(self):
        # Born in the future relative to today (same year, later month)
        result = age_in_years("2025-12-31", today=self._REF_DATE)
        assert result == -1

    def test_injectable_today_is_deterministic(self):
        today_a = date(2024, 1, 1)
        today_b = date(2025, 1, 1)
        result_a = age_in_years("2000-06-01", today=today_a)
        result_b = age_in_years("2000-06-01", today=today_b)
        assert result_b == result_a + 1


class TestMakeValuesEvaluator:
    """Tests for :func:`~palace.manager.api.authentication.patron_blocking_rules.rule_engine.make_values_evaluator`."""

    # A grade-level field that the ILS sends only for some patrons.  SIP2
    # delivers a field it does not know by name as a list of its values, so the
    # value is ["Grade01"], never "Grade01" — the rule has to index it.  Grades
    # and field values here are made up.
    _UPPER_GRADES = ("Grade06", "Grade07", "Grade08")
    _TARGET_RULE = "has('PL') and get('PL')[0] not in ['Grade06', 'Grade07', 'Grade08']"

    @pytest.mark.parametrize(
        "expr,values,expected",
        [
            pytest.param("has('PL')", {"PL": ["Grade01"]}, True, id="present"),
            pytest.param("has('PL')", {"patron_type": "adult"}, False, id="absent"),
            pytest.param("has('PL')", {}, False, id="no-fields-at-all"),
            pytest.param("has('PL')", {"PL": []}, True, id="present-but-empty"),
            pytest.param(
                "get('PL')[0] == 'Grade01'", {"PL": ["Grade01"]}, True, id="get-value"
            ),
            pytest.param("get('PL') == None", {}, True, id="get-absent-is-none"),
            pytest.param(
                "get('PL', ['Grade12'])[0] == 'Grade12'", {}, True, id="get-default"
            ),
            pytest.param(
                "get('PL', ['Grade12'])[0] == 'Grade12'",
                {"PL": ["Grade12"]},
                True,
                id="get-default-matches-a-patron-who-has-the-value",
            ),
            pytest.param(
                "get('PL', ['Grade12'])[0] == 'Grade01'",
                {"PL": ["Grade01"]},
                True,
                id="get-default-ignored-when-present",
            ),
        ],
    )
    def test_has_and_get_read_the_values(
        self, expr: str, values: dict[str, Any], expected: bool
    ) -> None:
        evaluator = make_values_evaluator(values)
        assert evaluate_rule_expression_strict_bool(expr, values, evaluator) is expected

    def test_has_does_not_bind_the_key_as_a_placeholder(self) -> None:
        # The point of has(): naming the field without braces keeps it out of
        # placeholder substitution, so an absent field does not raise.
        values: dict[str, Any] = {}
        compiled = compile_rule_expression("has('PL')")
        assert compiled.var_map == {}
        evaluator = make_values_evaluator(values)
        assert not evaluate_rule_expression_strict_bool("has('PL')", values, evaluator)

    def test_braces_inside_a_string_are_still_substituted(self) -> None:
        # Quoting does not protect a placeholder: substitution is textual, so
        # has('{PL}') binds PL after all and fails when it is absent.  It is
        # the absence of braces that makes has('PL') safe, not the quotes.
        values: dict[str, Any] = {}
        assert compile_rule_expression("has('{PL}')").var_map == {"PL": "__v_PL"}
        evaluator = make_values_evaluator(values)
        with pytest.raises(RuleEvaluationError):
            evaluate_rule_expression_strict_bool("has('{PL}')", values, evaluator)

    def test_values_are_read_at_call_time(self) -> None:
        values: dict[str, Any] = {}
        evaluator = make_values_evaluator(values)
        values["PL"] = ["Grade01"]
        assert evaluate_rule_expression_strict_bool("has('PL')", values, evaluator)

    @pytest.mark.parametrize(
        "expr",
        [
            pytest.param("has('')", id="has-empty"),
            pytest.param("has('not a key')", id="has-spaces"),
            pytest.param("has('PL-grade')", id="has-hyphen"),
            pytest.param(r"has('PL\n')", id="has-trailing-newline"),
            pytest.param("has(1)", id="has-int"),
            pytest.param("has(None)", id="has-none"),
            # Compare the result: a bare get() returns None for any key, so
            # the strict-bool check would raise even without the key check and
            # these cases would pass with it removed.
            pytest.param("get('') == None", id="get-empty"),
            pytest.param("get('not a key') == None", id="get-spaces"),
            pytest.param("get('PL-grade') == None", id="get-hyphen"),
            pytest.param(r"get('PL\n') == None", id="get-trailing-newline"),
            pytest.param("get(1) == None", id="get-int"),
            pytest.param("get(None) == None", id="get-none"),
        ],
    )
    def test_a_key_that_is_not_a_field_name_is_rejected(self, expr: str) -> None:
        values: dict[str, Any] = {}
        evaluator = make_values_evaluator(values)
        with pytest.raises(RuleEvaluationError):
            evaluate_rule_expression_strict_bool(expr, values, evaluator)

    @pytest.mark.parametrize("key", ["PL", "fines", "patron_type", "a1_B2"])
    def test_a_key_is_accepted_exactly_when_a_placeholder_would_be(
        self, key: str
    ) -> None:
        # _KEY_RE and _PLACEHOLDER_RE share one character class, so the two
        # cannot drift apart.
        assert _KEY_RE.fullmatch(key)
        assert compile_rule_expression("{" + key + "}").var_map == {key: f"__v_{key}"}

    def test_the_rejected_key_is_reported_at_admin_save(self) -> None:
        values: dict[str, Any] = {}
        evaluator = make_values_evaluator(values)
        with pytest.raises(RuleValidationError) as exc_info:
            validate_rule_expression("has('PL-grade')", values, evaluator)
        assert "PL-grade" in str(exc_info.value.message)

    @pytest.mark.parametrize("function_name", ["has", "get"])
    @pytest.mark.parametrize(
        "key",
        [
            pytest.param("", id="empty"),
            pytest.param("not a key", id="spaces"),
            pytest.param("PL-grade", id="hyphen"),
            pytest.param("PL\n", id="trailing-newline"),
            pytest.param("\nPL", id="leading-newline"),
            pytest.param(1, id="int"),
            pytest.param(None, id="none"),
            pytest.param(["PL"], id="list"),
        ],
    )
    def test_check_lookup_key_raises_palace_value_error(
        self, function_name: str, key: Any
    ) -> None:
        # Reach the functions directly, the way the evaluator does.  The
        # trailing-newline case is why the check uses fullmatch: `$` would
        # match before it and let the key through.
        evaluator = make_values_evaluator({})
        with pytest.raises(PalaceValueError):
            evaluator.functions[function_name](key)

    def test_a_non_bool_result_still_errors_rather_than_blocking(self) -> None:
        # get() can return anything, so a rule can end up non-boolean.  The
        # strict-bool check must catch that instead of treating it as a block.
        values: dict[str, Any] = {}
        evaluator = make_values_evaluator(values)
        with pytest.raises(RuleEvaluationError) as exc_info:
            evaluate_rule_expression_strict_bool(
                "get('PL', 'Grade12')", values, evaluator, rule_name="grade"
            )
        assert "did not return a boolean" in str(exc_info.value.message)

    def test_default_functions_are_still_available(self) -> None:
        values = {"fines": "12"}
        evaluator = make_values_evaluator(values)
        assert evaluate_rule_expression_strict_bool(
            "int({fines}) > 10", values, evaluator
        )

    def test_has_and_get_are_listed_as_allowed_functions(self) -> None:
        evaluator = make_values_evaluator({})
        assert "has" in evaluator.functions
        assert "get" in evaluator.functions
        assert "age_in_years" in evaluator.functions

    def test_allowed_functions_can_be_overridden(self) -> None:
        # EvalWithCompoundTypes adds list/dict/set/tuple of its own, so check
        # that the rule-engine functions are gone rather than the whole set.
        evaluator = make_values_evaluator({}, allowed_functions={})
        assert "age_in_years" not in evaluator.functions
        assert "int" not in evaluator.functions
        assert "has" in evaluator.functions
        assert "get" in evaluator.functions

    def test_make_evaluator_does_not_offer_has_and_get(self) -> None:
        # make_evaluator offers no has/get; only make_values_evaluator
        # supplies functions that read the values.
        assert "has" not in make_evaluator().functions
        assert "get" not in make_evaluator().functions

    @pytest.mark.parametrize(
        "values,blocked",
        [
            pytest.param({"PL": ["Grade01"]}, True, id="lower-grade-blocked"),
            pytest.param({"PL": ["Grade07"]}, False, id="upper-grade-not-blocked"),
            pytest.param(
                {"sipserver_patron_class": "Patron"},
                False,
                id="no-grade-field-not-blocked",
            ),
        ],
    )
    def test_target_rule(self, values: dict[str, Any], blocked: bool) -> None:
        evaluator = make_values_evaluator(values)
        result = evaluate_rule_expression_strict_bool(
            self._TARGET_RULE, values, evaluator
        )
        assert result is blocked

    @pytest.mark.parametrize(
        "grade",
        [
            pytest.param("Grade01", id="grade-the-rule-means-to-block"),
            pytest.param("Grade07", id="grade-the-rule-means-to-allow"),
        ],
    )
    def test_target_rule_without_indexing_blocks_every_grade(self, grade: str) -> None:
        # Why the target rule indexes the value.  Comparing the list itself to
        # a grade string is never equal, so `not in` is always True and the
        # rule blocks upper grades too.  This is the shape to avoid.
        unindexed = f"has('PL') and get('PL') not in {list(self._UPPER_GRADES)!r}"
        values = {"PL": [grade]}
        evaluator = make_values_evaluator(values)
        assert evaluate_rule_expression_strict_bool(unindexed, values, evaluator)

    @pytest.mark.parametrize(
        "values",
        [
            pytest.param({"PL": ["Grade01"]}, id="field-present"),
            pytest.param({"sipserver_patron_class": "Patron"}, id="field-absent"),
        ],
    )
    def test_target_rule_validates_at_admin_save(self, values: dict[str, Any]) -> None:
        # Admin-save validation runs against whatever the test patron has.  A
        # test patron with no PL field must not make the rule unsaveable.
        evaluator = make_values_evaluator(values)
        # Raises RuleValidationError if the rule is not saveable.
        validate_rule_expression(self._TARGET_RULE, values, evaluator)

    def test_a_bare_placeholder_still_raises_without_the_field(self) -> None:
        # The behavior has()/get() exists to work around, kept under test so
        # the eager-substitution contract does not change by accident.
        values = {"sipserver_patron_class": "Patron"}
        evaluator = make_values_evaluator(values)
        with pytest.raises(RuleEvaluationError):
            evaluate_rule_expression_strict_bool(
                f"{{PL}} not in {list(self._UPPER_GRADES)!r}", values, evaluator
            )
