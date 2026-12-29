# Security advisories

Upgrade to the [latest release](https://github.com/doug-martin/goqu/releases/latest) if you are affected. Each entry lists the first version with its fix; earlier entries do not include the later fixes.

---

## SQL injection through a negative number after a minus sign

- Ecosystem: Go, package `github.com/doug-martin/goqu/v9`
- Affected versions: `>= 9.0.0, < 9.27.2`
- Patched version: `9.27.2`
- Severity: high
- CWE: CWE-89

The older `github.com/doug-martin/goqu/v7` and `github.com/doug-martin/goqu/v8` modules write numbers the same way and are affected too. They will not be patched; upgrade to v9.

### Impact

When goqu generates interpolated (non prepared) SQL, a negative number bound to a `?` that directly follows a minus sign was written without a space, so `goqu.L("stock-?", -1)` became `stock--1`. PostgreSQL, SQLite and SQL Server treat `--` as the start of a comment, so the rest of the line was ignored.

- A negative number alone removes the rest of the line, for example the `WHERE` clause of an `UPDATE`.
- When the number is negative, for whatever reason, an attacker who controls a string value later on the same line can run arbitrary SQL: the comment removes the opening quote of the string, and a newline in the value ends the comment. The attacker does not need to control the number.

Only applications that write a `?` directly after a minus sign in a literal expression are affected. `stock - ?`, with a space, is not affected. Arguments of prepared statements (`Prepared(true)`, which is not the default) are not affected, but values in the `TargetWhere` and `TargetCols` conflict targets (added in v9.26.0) are always interpolated, even in prepared statements.

MySQL is not affected, because it requires whitespace after `--`. A custom dialect is affected if its database does not.

### Patches

Fixed in v9.27.2. A space is now written between a minus sign and a negative number (`stock- -1`).

SQL text that you write yourself is not changed. A nested literal that starts with a minus sign, such as `goqu.L("stock-?", goqu.L("-?", 5))`, still produces `--`, in prepared statements too, and needs a space (`stock - ?`).

### Workarounds

Write a space between the minus sign and the placeholder (`stock - ?`). This works everywhere. Prepared statements (`Prepared(true)`) also avoid the problem, except for `TargetWhere` and `TargetCols`.

### Credits

Reported and fixed by Zackary Loevseth ([GitHub](https://github.com/ZackaryLoevseth), [LinkedIn](https://www.linkedin.com/in/zackaryloevseth/)).

### References

- Issue: https://github.com/doug-martin/goqu/issues/541

---

## SQL injection through string literal escaping in the sqlserver dialect

- Ecosystem: Go, package `github.com/doug-martin/goqu/v9`
- Affected versions: `>= 9.7.0, < 9.24.0`
- Patched version: `9.24.0`
- Severity: high
- CWE: CWE-89

### Impact

When the `sqlserver` dialect generates interpolated (non prepared) SQL, a single quote inside a string value was escaped as `\'`. SQL Server does not treat a backslash as an escape character, so the quote that follows the backslash ended the string literal early. An attacker who controls a string value that an application interpolates into a query can break out of the literal and run arbitrary SQL.

For the value `' OR 1=1 --` the generated literal was `'\' OR 1=1 --'`.

Only applications that use the `sqlserver` dialect and do not use prepared statements (`Prepared(true)`, which is not the default) with untrusted string values are affected. Values sent as prepared statement arguments are not affected.

### Patches

Fixed in v9.24.0. The `sqlserver` dialect now escapes only the single quote, by doubling it (`''`), which is the T-SQL string literal rule.

### Workarounds

Use prepared statements (`Prepared(true)`) for queries that include untrusted values, or validate and escape untrusted values before passing them to goqu.

### References

- Fix: https://github.com/doug-martin/goqu/pull/492
- Issue: https://github.com/doug-martin/goqu/issues/411

---

## SQL injection through unescaped quote characters in quoted identifiers

- Ecosystem: Go, package `github.com/doug-martin/goqu/v9`
- Affected versions: `>= 9.0.0, < 9.24.0`
- Patched version: `9.24.0`
- Severity: medium
- CWE: CWE-89

### Impact

goqu wrote schema, table and column names between the dialect's identifier quote character (a double quote, or a backtick for the mysql and sqlite3 dialects) without escaping a quote character contained in the name. An application that passes untrusted input as an identifier (for example `goqu.C(userInput)`, `goqu.I(userInput)` or `goqu.T(userInput)`) allowed that input to close the quoted identifier and inject arbitrary SQL.

For the identifier ``a" FROM x; --`` the generated SQL was `"a" FROM x; --"`.

This affects interpolated and prepared statements alike, because identifiers are never sent as arguments. Applications that only use fixed identifiers, or validate identifiers against an allow list, are not affected.

### Patches

Fixed in v9.24.0. A quote character inside an identifier is now doubled (`"a"" FROM x; --"`), as the SQL standard and all built in dialects expect.

### Workarounds

Never pass untrusted input as an identifier. Validate identifiers against an allow list of known schema, table and column names.

### References

- Fix: https://github.com/doug-martin/goqu/pull/487
- Issue: https://github.com/doug-martin/goqu/issues/428
