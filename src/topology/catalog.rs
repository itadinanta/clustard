//! Shared plumbing for the statement catalog `query/queries.toml`
//! (DESIGN § 15): embedded with `include_str!`, parsed with `toml_edit`
//! (default features off — serde-free, ADR-0003 spirit), rendered with
//! validated identifiers at store connect. Backend stores own their
//! catalog *section*; this module owns the *mechanics* (lookup,
//! substitution, identifier validation) shared by every backend.

use toml_edit::{DocumentMut, Item};

use crate::core::{Error, Result};

/// The whole statement catalog, embedded at compile time (DESIGN § 15:
/// `query/queries.toml` at the crate root).
pub(super) const QUERIES: &str = include_str!("../../query/queries.toml");

/// `[<section>.<group>.<key>]` string value from the embedded catalog,
/// where `section` is a dotted table path (e.g. `postgres.cluster`).
pub(super) fn template<'d>(
    document: &'d DocumentMut,
    section: &str,
    group: &str,
    key: &str,
) -> Result<&'d str> {
    let mut table = document.as_table();
    for part in section.split('.').chain(std::iter::once(group)) {
        table = table
            .get(part)
            .and_then(Item::as_table)
            .ok_or_else(|| catalog_err(format!("section `{section}.{group}` is missing")))?;
    }
    table
        .get(key)
        .and_then(Item::as_str)
        .ok_or_else(|| catalog_err(format!("no statement at `{section}.{group}.{key}`")))
}

/// Plain text substitution of the validated identifiers, then a leftover
/// placeholder check on **identifier-shaped** braces: every `{name}` token
/// in this catalog is ours, so one that survives means an unknown
/// placeholder reached the server. Braces that are not identifier-shaped
/// pass through — CQL's replication map literal (`{'class': …}`) uses them.
pub(super) fn render(sql: &str, vars: &[(&str, &str)]) -> Result<String> {
    let mut sql = sql.to_string();
    for (name, value) in vars {
        sql = sql.replace(&format!("{{{name}}}"), value);
    }
    if has_identifier_brace(&sql) {
        return Err(catalog_err(format!("unresolved placeholder in: {sql}")));
    }
    Ok(sql)
}

/// True when a `{name}` token (identifier-shaped contents) survives
/// substitution; non-identifier brace contents are language literals.
fn has_identifier_brace(sql: &str) -> bool {
    let mut rest = sql;
    while let Some((_, braced)) = rest.split_once('{') {
        if let Some(inner) = braced.split('}').next()
            && !inner.is_empty()
            && inner.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        {
            return true;
        }
        rest = braced;
    }
    false
}

/// Rejects anything that is not a lowercase identifier
/// (`[a-z][a-z0-9_]{0,47}`) — the catalog interpolates it unquoted, so
/// only a known-safe shape may reach the server (ported from rnkr-rs;
/// the same rule serves PostgreSQL schemas and Cassandra keyspaces).
/// Redis interpolates only crate-owned prefix constants (never user
/// input), so nothing needs validating there and the helpers are only
/// compiled for the SQL-family backends.
#[cfg(any(feature = "postgres", feature = "cassandra"))]
pub(super) fn validate_lowercase(kind: &str, value: &str) -> Result<()> {
    let valid = !value.is_empty()
        && value.len() <= 48
        && value.starts_with(|c: char| c.is_ascii_lowercase())
        && value
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(invalid_identifier(kind, value))
    }
}

/// Rejects anything that is not a non-empty lowercase identifier fragment
/// (`[a-z0-9_]+`), same rule as [`validate_lowercase`] minus the
/// leading-letter requirement.
#[cfg(any(feature = "postgres", feature = "cassandra"))]
pub(super) fn validate_prefix(prefix: &str) -> Result<()> {
    let valid = !prefix.is_empty()
        && prefix
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(invalid_identifier("table prefix", prefix))
    }
}

#[cfg(any(feature = "postgres", feature = "cassandra"))]
fn invalid_identifier(kind: &str, value: &str) -> Error {
    Error::Store(format!(
        "query/queries.toml: invalid {kind} identifier `{value}`"
    ))
}

pub(super) fn catalog_err(reason: impl std::fmt::Display) -> Error {
    Error::Store(format!("query/queries.toml: {reason}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn render_substitutes_and_flags_identifier_placeholders() {
        let vars = [("table", "members")];
        assert_eq!(
            render("SELECT * FROM {table}", &vars).unwrap(),
            "SELECT * FROM members"
        );
        assert!(matches!(
            render("SELECT {unknown} FROM x", &vars),
            Err(Error::Store(_))
        ));
        // CQL's replication map literal survives: its braces are not
        // identifier-shaped.
        let replicated = render(
            "CREATE KEYSPACE {table} WITH replication = {'class': 'SimpleStrategy'}",
            &vars,
        )
        .unwrap();
        assert!(replicated.contains("{'class': 'SimpleStrategy'}"));
    }

    #[cfg(any(feature = "postgres", feature = "cassandra"))]
    #[test]
    fn identifier_rules_match_the_catalog_contract() {
        assert!(validate_lowercase("schema", "clustard").is_ok());
        for bad in ["", "Upper", "1x", "a-b", &"x".repeat(49)] {
            assert!(validate_lowercase("schema", bad).is_err(), "reject `{bad}`");
        }
        assert!(validate_prefix("c_").is_ok());
        for bad in ["", "A_", "x-y"] {
            assert!(validate_prefix(bad).is_err(), "reject prefix `{bad}`");
        }
    }
}
