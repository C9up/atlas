//! The code at the head of every error atlas-db returns.
//!
//! The NAPI boundary hands JavaScript a string, so a refusal starts with its
//! code: `E_ATLAS_<REASON>: message`. `src/utils/nativeErrors.ts` turns it into
//! the class the code names, the native error kept as `cause`.
//!
//! An error raised by the database or by the driver is coded by what a caller
//! does about it, not by the call that met it: see [`driver_error`].

use std::fmt::Display;

/// The database refused a statement, or the driver failed while running it.
pub const QUERY_FAILED: &str = "E_ATLAS_QUERY_FAILED";
/// The server could not be reached, or the connection broke.
pub const CONNECTION_FAILED: &str = "E_ATLAS_CONNECTION_FAILED";
/// The connection options cannot be used: a URL, an sslmode, a TLS file.
pub const INVALID_CONNECTION_CONFIG: &str = "E_ATLAS_INVALID_CONNECTION_CONFIG";
/// A SQLite pragma atlas cannot apply.
pub const INVALID_PRAGMA: &str = "E_ATLAS_INVALID_PRAGMA";
/// A parameter that does not fit the type the database expects at its place.
pub const INVALID_BINDING: &str = "E_ATLAS_INVALID_BINDING";
/// A value the database returned that atlas cannot read.
pub const DECODE_FAILED: &str = "E_ATLAS_DECODE_FAILED";
/// An isolation level that is not one of the four SQL names.
pub const INVALID_ISOLATION_LEVEL: &str = "E_ATLAS_INVALID_ISOLATION_LEVEL";
/// A statement, a commit or a rollback on a transaction already committed or
/// rolled back.
pub const TRANSACTION_FINISHED: &str = "E_ATLAS_TRANSACTION_FINISHED";
/// A commit of a PostgreSQL transaction that a failed statement aborted: the
/// server would roll it back, so it is rolled back and reported.
pub const TRANSACTION_ABORTED: &str = "E_ATLAS_TRANSACTION_ABORTED";

/// `CODE: message`.
pub fn coded(code: &str, message: impl Display) -> String {
    format!("{code}: {message}")
}

/// A `sqlx` error, coded by what a caller does about it. `context` names the
/// step that failed (`Query failed`, `COMMIT failed`…).
///
/// - The database refused the statement: `E_ATLAS_QUERY_FAILED`, with the
///   database's own code in brackets when it gave one. That is the SQLSTATE on
///   PostgreSQL and MySQL (`23505`, `23000`) and the extended result code on
///   SQLite (`2067`).
/// - The server could not be reached, or the connection broke or timed out:
///   `E_ATLAS_CONNECTION_FAILED`.
/// - The connection options cannot be used: `E_ATLAS_INVALID_CONNECTION_CONFIG`.
/// - A parameter could not be encoded: `E_ATLAS_INVALID_BINDING`.
/// - A returned value could not be read: `E_ATLAS_DECODE_FAILED`.
/// - Anything else the driver raises: `E_ATLAS_QUERY_FAILED`.
pub fn driver_error(context: &str, error: &sqlx::Error) -> String {
    match error {
        sqlx::Error::Database(database) => match database.code() {
            Some(code) => format!("{QUERY_FAILED}: [{code}] {context}: {error}"),
            None => format!("{QUERY_FAILED}: {context}: {error}"),
        },
        // Every connection stayed taken. A query sent beside an open transaction,
        // rather than through it, waits this way for a connection that the
        // transaction itself holds.
        sqlx::Error::PoolTimedOut => format!(
            "{CONNECTION_FAILED}: {context}: {error}: all the pool's connections are in use. An \
             open transaction holds one until it ends: inside it, run the queries on the \
             transaction, or raise the pool's maximum"
        ),
        sqlx::Error::Io(_)
        | sqlx::Error::Tls(_)
        | sqlx::Error::PoolClosed
        | sqlx::Error::WorkerCrashed => format!("{CONNECTION_FAILED}: {context}: {error}"),
        sqlx::Error::Configuration(_) => {
            format!("{INVALID_CONNECTION_CONFIG}: {context}: {error}")
        }
        sqlx::Error::Encode(_) => format!("{INVALID_BINDING}: {context}: {error}"),
        sqlx::Error::Decode(_)
        | sqlx::Error::ColumnDecode { .. }
        | sqlx::Error::TypeNotFound { .. }
        | sqlx::Error::ColumnNotFound(_)
        | sqlx::Error::ColumnIndexOutOfBounds { .. } => {
            format!("{DECODE_FAILED}: {context}: {error}")
        }
        _ => format!("{QUERY_FAILED}: {context}: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_connection_fault_is_not_a_query_failure() {
        for error in [
            sqlx::Error::PoolTimedOut,
            sqlx::Error::PoolClosed,
            sqlx::Error::WorkerCrashed,
            sqlx::Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)),
        ] {
            let message = driver_error("Query failed", &error);
            assert!(
                message.starts_with("E_ATLAS_CONNECTION_FAILED: Query failed: "),
                "{message}"
            );
        }
    }

    #[test]
    fn unusable_options_are_a_config_error() {
        let error = sqlx::Error::Configuration("bad port".into());
        let message = driver_error("Database connection failed", &error);
        assert!(
            message.starts_with("E_ATLAS_INVALID_CONNECTION_CONFIG: Database connection failed: "),
            "{message}"
        );
    }

    #[test]
    fn decode_and_encode_failures_have_their_codes() {
        let decode = driver_error("Query failed", &sqlx::Error::ColumnNotFound("id".into()));
        assert!(decode.starts_with("E_ATLAS_DECODE_FAILED: "), "{decode}");
        let encode = driver_error("Execute failed", &sqlx::Error::Encode("too long".into()));
        assert!(encode.starts_with("E_ATLAS_INVALID_BINDING: "), "{encode}");
    }

    #[test]
    fn any_other_driver_error_is_a_query_failure() {
        let message = driver_error("Query failed", &sqlx::Error::Protocol("unexpected".into()));
        assert!(
            message.starts_with("E_ATLAS_QUERY_FAILED: Query failed: "),
            "{message}"
        );
    }
}
