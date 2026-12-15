# Patron Blocking Rules — Allowed Functions

Patron blocking rule expressions are evaluated by a locked-down
[simpleeval](https://github.com/danthedeckie/simpleeval) sandbox.
Only the functions listed below may be called inside a rule expression.
Any reference to an unlisted function causes the rule to **fail open**
(the patron is not blocked at runtime; the rule is accepted at admin-save time,
though there is feedback in the Admin UI warning the user that there is a problem
with the rule).

---

## `age_in_years`

Calculates the age of a person in **whole years** from a date string.
Use this to write rules that gate access by age (e.g. block minors or
enforce senior-only services).

### Signature

```text
age_in_years(date_str, fmt=None) -> int
```

### Parameters

| Parameter  | Type            | Required |
|------------|-----------------|----------|
| `date_str` | `str`           | Yes      |
| `fmt`      | `str` or `None` | No       |

- **`date_str`** — A date string representing the person's date of birth.
  ISO 8601 format (`YYYY-MM-DD`) is tried first; if that fails,
  `dateutil.parser` is used as a fallback, accepting most common
  human-readable formats (e.g. `"Jan 1, 1990"`, `"01/01/1990"`).
- **`fmt`** — An explicit
  [`strptime`](https://docs.python.org/3/library/datetime.html#datetime.datetime.strptime)
  format string (e.g. `"%d/%m/%Y"`). When supplied, no automatic parsing
  is attempted.

### Returns

`int` — The person's age in complete years (fractional years are truncated,
not rounded).

### Raises

`ValueError` — If `date_str` cannot be parsed (either by ISO 8601, the
supplied `fmt`, or `dateutil`). At runtime this causes the rule to
**fail open**.

### Examples

```python
# Block patrons under 18 (field returned verbatim from the remote patron_information call)
age_in_years({polaris_patron_birthdate}) < 18

# Block patrons under 18 using an explicit strptime format
age_in_years({dob_field}, "%d/%m/%Y") < 18

# Block patrons aged 65 or over (e.g. senior-only restriction)
age_in_years({polaris_patron_birthdate}) >= 65
```

---

## `get`

Reads a field by name and returns its value, or a default when the field is
not there. Unlike a `{field_name}` placeholder, the field name is written as
a plain string, so the rule does not fail when the field is missing. Use it
with [`has`](#has) for fields that the remote `patron_information` call only
sends for some patrons.

### Signature

```text
get(key, default=None) -> Any
```

### Parameters

| Parameter | Type  | Required |
|-----------|-------|----------|
| `key`     | `str` | Yes      |
| `default` | `Any` | No       |

- **`key`** — The field name, without braces, as a quoted string (e.g.
  `get('PL')`). It may hold only letters, digits and underscores — the same
  characters a `{placeholder}` may hold. Anything else raises a `ValueError`
  and causes the rule to **fail open**.
- **`default`** — What to return when the field is not there. Defaults to
  `None`.

### Returns

The field's value, or `default` when the field is not there.

### Raises

`ValueError` — If `key` is not a string that could be a field name. At runtime
this causes the rule to **fail open**.

### Examples

```python
# Block PLAY Card holders below grade 6, where the grade field is only sent
# for PLAY Card holders
has('PL') and get('PL') not in ['Grade06', 'Grade07', 'Grade08', 'Grade09', 'Grade10', 'Grade11', 'Grade12']

# Treat a missing field as a known value
get('PL', 'Grade12') == 'Grade12'
```

A rule must still end in a `True` or `False`. `get` can return anything, so
`get('PL', 'Grade12')` on its own is not a rule — compare its result to
something.

---

## `has`

Reports whether a field was sent for this patron. The field name is written as
a plain string, so asking about a field that is not there is safe.

### Signature

```text
has(key) -> bool
```

### Parameters

| Parameter | Type  | Required |
|-----------|-------|----------|
| `key`     | `str` | Yes      |

- **`key`** — The field name, without braces, as a quoted string (e.g.
  `has('PL')`). The same character rules as [`get`](#get) apply.

### Returns

`bool` — `True` if the field was sent for this patron, `False` if not.

### Raises

`ValueError` — If `key` is not a string that could be a field name. At runtime
this causes the rule to **fail open**.

### Examples

```python
# Block only patrons who have a grade-level field below grade 6
has('PL') and get('PL') not in ['Grade06', 'Grade07', 'Grade08']

# Block patrons for whom the ILS sent no expiry date at all
not has('expire_date')
```

---

## `int`

Converts a value to a Python `int`. Useful when the remote
patron_information call returns a numeric field as a string (a common
occurrence) and you need to compare it numerically rather than
lexicographically.

### Signature

```text
int(value) -> int
```

### Parameters

| Parameter | Type  | Required |
|-----------|-------|----------|
| `value`   | `Any` | Yes      |

- **`value`** — The value to convert. Typically a string such as `"3"` or
  a float such as `2.9`. Any value accepted by Python's built-in `int()` is
  valid. Passing a non-numeric string (e.g. `"adult"`) raises a `ValueError`
  and causes the rule to **fail open**.

### Returns

`int` — The integer representation of `value`. Floating-point values are
**truncated** toward zero (e.g. `int("2.9")` raises `ValueError`; pass a
float literal or cast via `{field} * 1` first if you need truncation of
floats).

### Raises

`ValueError` — If `value` cannot be converted to an integer. At runtime
this causes the rule to **fail open**.

### Examples

```python
# Block patron class codes above 2 (returned as a string by the remote patron_information call)
int({sipserver_patron_class}) > 2

# Block if a numeric expiry-year field indicates an expired account
int({expire_year}) < 2025
```

---

## Notes

- **String methods are available** — methods on Python `str` values can be
  called directly on string-valued placeholders. For example, to check
  whether a patron identifier starts with a certain prefix:

  ```python
  {patron_identifier}.startswith("1234")
  ```

- **Fail-open behaviour** — any function call that raises an exception
  (e.g. an unparseable date or a non-numeric string passed to `int()`)
  causes the rule to be **skipped** at runtime (the patron is not blocked
  by that rule) and the rule to be **accepted** at admin-save time (with
  a warning in the Admin UI that there is a problem with the rule). Write
  test rules carefully using representative patron data before enabling
  them in production.
- **No other builtins** — Python builtins such as `len`, `str`, `float`,
  `abs`, and `round` are **not** available. If you need additional
  functions, request them via the standard feature-request process so they
  can be reviewed and added to `DEFAULT_ALLOWED_FUNCTIONS` in
  `rule_engine.py`.
- **Placeholder syntax** — field values from the remote patron_information
  call are referenced as `{field_name}`. All fields returned by the
  `patron_information` command are available, plus the normalised `{fines}`
  key (a `float` derived from `fee_amount`).
- **Fields that are not always sent** — every `{field_name}` in a rule is
  resolved *before* the rule runs, so a rule that names a field the patron
  does not have fails open and logs an error, whatever the rest of the rule
  says. Guards and `and` do not help: `{PL} != 'Grade06' and
  {sipserver_patron_class} == 'PLAY Card'` still fails for a patron with no
  `PL` field. For a field the ILS sends only for some patrons, use
  [`has`](#has) and [`get`](#get), which name the field as a string and so
  are not resolved in advance.
