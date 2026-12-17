# Patron Blocking Rules — Allowed Functions

Patron blocking rule expressions are evaluated by a locked-down
[simpleeval](https://github.com/danthedeckie/simpleeval) sandbox.
Only the functions listed below may be called inside a rule expression.

A rule that names an unlisted function is still **saved** — saving the
authentication service checks the rule's name, length and message, but does not
evaluate the expression. The error shows up in the two places that do evaluate
it: the Admin UI's rule validation **rejects** the rule and names the allowed
functions, and at authentication time the rule **fails open** (it is logged and
skipped, and the patron is not blocked by it). See
[Where rule errors show up](#notes).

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
# Block patrons whose grade-level field is not one of the listed grades.
# A field the Palace Manager does not know by name arrives as a list,
# hence the [0] — see "Some fields arrive as lists" below.
has('PL') and get('PL')[0] not in ['Grade06', 'Grade07', 'Grade08']

# Treat a missing field as a known value.  The default has to have the same
# shape as the stored value, so a list-shaped field needs a list default:
# with a plain 'Grade12' default this matches ONLY patrons who have no PL.
get('PL', ['Grade12'])[0] == 'Grade12'
```

`get` can return any value, and a rule must produce `True` or `False`, so
compare its result to something rather than leaving it on its own:
`get('PL', ['Grade12'])` is not a rule.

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
# Block only patrons who have a grade-level field below grade 6.
# Every grade that must NOT be blocked has to be listed: the test is
# "not one of these", so a grade left out of the list is blocked.
has('PL') and get('PL')[0] not in ['Grade06', 'Grade07', 'Grade08', 'Grade09', 'Grade10', 'Grade11', 'Grade12']

# Block patrons for whom the ILS sent no expiry date at all
not has('sipserver_patron_expiration')
```

Take care with the second form. `has()` cannot tell a field the patron does
not have from a field name you have misspelled, so `not has('sipserver_patron_expiraton')`
blocks **everybody**. Validation cannot catch that either — see
[Notes](#notes).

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

## Worked example — a field that is only sent for some patrons

SIP2 servers send different fields for different patrons. A library that sends
pupils in grades PK-5 to a separate catalog may have a grade-level field, `PL`,
that the ILS only fills in for pupil cards. Written the obvious way, the rule
breaks for everybody else:

```python
# WRONG — fails for every patron whose record has no PL field
{PL} not in ['Grade06', 'Grade07', 'Grade08', 'Grade09', 'Grade10', 'Grade11', 'Grade12']
```

Adding a guard does **not** help, in either order:

```python
# STILL WRONG — both of these fail for a patron with no PL field
{PL} != 'Grade06' and {sipserver_patron_class} == 'PLAY Card'
{sipserver_patron_class} == 'PLAY Card' and {PL} != 'Grade06'
```

Every `{field_name}` in a rule is replaced by a variable and given a value
*before* the rule is evaluated. A field the patron does not have has no value to
give, so the rule fails while its values are being collected — before any
comparison runs and before `and` can stop early. The result is a logged error on
every authentication by every patron without the field, so one rule aimed at a
few hundred pupils can produce thousands of errors a day.

Write it with [`has`](#has) and [`get`](#get) instead:

```python
# STILL WRONG — PL arrives as a list, so this blocks every grade, 6-12 included
has('PL') and get('PL') not in ['Grade06', 'Grade07', 'Grade08', 'Grade09', 'Grade10', 'Grade11', 'Grade12']

# RIGHT
has('PL') and get('PL')[0] not in ['Grade06', 'Grade07', 'Grade08', 'Grade09', 'Grade10', 'Grade11', 'Grade12']
```

`PL` is not one of the SIP2 fields the Palace Manager knows by name, so its
value arrives as a **list**: `['Grade03']`, not `'Grade03'`. A list never equals
a grade string, so without the `[0]` the `not in` test is always true and the
rule blocks every patron who has the field. Read
[Some fields arrive as lists](#notes) before writing a rule
against a field that is not in the list the validation screen shows as a plain
string.

`has('PL')` works where `{PL}` cannot because it writes the field name
**without braces**. Substitution looks for `{...}`, finds nothing to replace,
and so collects no value for `PL` in advance; nothing can fail before the rule
runs. `has('PL')` then simply reports `False`, `and` stops there, and the patron
is not blocked.

It is the missing braces that do this, not the quotes. Substitution is textual
and does not know where a string begins, so `has('{PL}')` **is** rewritten and
fails exactly like a bare `{PL}`. Write the name plain: `has('PL')`.

---

## Notes

- **String methods are available** — methods on Python `str` values can be
  called directly on string-valued placeholders. For example, to check
  whether a patron identifier starts with a certain prefix:

  ```python
  {patron_identifier}.startswith("1234")
  ```

- **Placeholder syntax** — field values from the remote patron_information
  call are referenced as `{field_name}`, plus the normalized `{fines}` key
  (a `float` derived from `fee_amount`).
- **Which fields exist varies from patron to patron** — the fields a
  `patron_information` response carries are not fixed. A field that is present
  for one patron may be absent for another at the same library: ILSes commonly
  send a field only for the kind of card it applies to. The Admin UI's rule
  validation shows the fields returned for *one* test patron, so a field listed
  there is not a field every patron has.

  Referencing an absent field as `{field_name}` makes the rule **fail open**
  and log an error on **every** authentication by a patron without it. That is
  harmless for the patron and noisy for everyone else: it fills the logs,
  can set off monitoring alarms, and writes the patron's fields into the log
  message each time. Use [`has`](#has) to guard any field that is not sent for
  every patron — see
  [the worked example](#worked-example--a-field-that-is-only-sent-for-some-patrons)
  above.
- **Some fields arrive as lists** — SIP2 allows a field to repeat, so not
  every value is a plain string. A SIP2 code the Palace Manager does not parse
  by name (such as `PL` or `PB`) is stored under its two-letter code with its
  value in a **list**. A few fields it does parse by name repeat as well, among
  them `screen_message` and the item lists, and those are lists too. Do not
  assume a field is a plain string because it is a documented SIP2 code.

  So `{PL}` and `get('PL')` give `['Grade03']`, not `'Grade03'`. A list never
  equals a string, which makes comparisons quietly do the opposite of what they
  look like: `get('PL') not in ['Grade06', ...]` is **always true**, and
  `{PL} == 'Grade03'` is **always false**. Index the value to compare it:

  ```python
  get('PL')[0] not in ['Grade06', 'Grade07']
  ```

  The validation screen shows the value it received, so a value displayed in
  brackets is a list and needs indexing.
- **Where rule errors show up** — a broken rule behaves differently in each of
  the three places it is handled:

  - *Saving the authentication service* — the rule is **accepted**. Only its
    name, uniqueness, length and message are checked; the expression is not
    evaluated at all.
  - *Admin UI rule validation* — the rule is **rejected**, with an
    explanation: an unlisted function (the allowed ones are named), a
    `{placeholder}` the test patron does not have, a syntax error, or a result
    that is not `True`/`False`. It runs the rule against a real patron fetched
    from the ILS.
  - *Authentication* — the rule **fails open**: the error is logged, that rule
    is skipped, the patron is **not** blocked by it, and the library's
    remaining rules are still evaluated.

  Validation cannot check a name inside `has()` or `get()`. A misspelled
  `{PL}` is rejected and the available fields are listed; a misspelled
  `has('Pl')` is accepted and quietly reports `False` for every patron, for
  ever. That is the price of being able to ask about a field that may be
  absent — there is no way to tell the two apart. Copy field names from the
  validation screen rather than typing them.

  Because saving does not evaluate anything, always validate a rule before
  relying on it, and validate it against patron data that represents the
  patrons it is meant to catch *and* the patrons it is meant to leave alone.
- **A rule must produce `True` or `False`** — a rule whose result is anything
  else (a string, a number, `None`) is rejected by validation and fails open at
  authentication time. This matters with [`get`](#get), which can return any
  value: compare its result to something rather than leaving it on its own.
- **No other builtins** — Python builtins such as `len`, `str`, `float`,
  `abs`, and `round` are **not** available. If you need additional
  functions, request them via the standard feature-request process so they
  can be reviewed and added to `DEFAULT_ALLOWED_FUNCTIONS` in
  `rule_engine.py`.
