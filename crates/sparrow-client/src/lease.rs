// SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
// SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

//! The cause a daemon reports when its connection lease ends a connection.
//!
//! The daemon sends the cause as the reason of the Cap'n Proto abort that closes the
//! connection. The reason is `connection lease closed: cause=CAUSE limit_seconds=N`; this
//! module is the only encoder and decoder of that text.

const MARKER: &str = "connection lease closed: ";

/// Which deadline of the connection lease ended a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseCause {
    /// The peer sent nothing for the idle deadline. A call whose reply is still pending
    /// counts as idle: only bytes from the peer renew the deadline.
    Idle,
    /// The connection reached its maximum age. Continuous traffic does not extend it.
    MaxAge,
}

/// A connection the daemon closed under its lease: the deadline that ended it and that
/// deadline's length.
///
/// The close is retryable. The same request goes to a new connection, which has a fresh
/// lease; the request's own retry contract decides whether repeating it is safe. An idle
/// close of an operation whose reply takes longer than the idle deadline repeats on every
/// attempt, so the caller narrows that operation instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseClose {
    /// The deadline that ended the connection.
    pub cause: LeaseCause,
    /// The length of that deadline in seconds.
    pub limit_seconds: u64,
}

impl LeaseClose {
    /// The reason text the daemon sends with the close.
    #[must_use]
    pub fn reason(&self) -> String {
        let cause = match self.cause {
            LeaseCause::Idle => "idle",
            LeaseCause::MaxAge => "max_age",
        };
        format!("{MARKER}cause={cause} limit_seconds={}", self.limit_seconds)
    }

    /// Decode a reason that contains the daemon's lease close text, or `None` for any other
    /// transport failure.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let (_, fields) = text.split_once(MARKER)?;
        let mut fields = fields.split_whitespace();
        let cause = match fields.next()?.strip_prefix("cause=")? {
            "idle" => LeaseCause::Idle,
            "max_age" => LeaseCause::MaxAge,
            _ => return None,
        };
        let limit_seconds = fields
            .next()?
            .strip_prefix("limit_seconds=")?
            .parse()
            .ok()?;
        Some(Self {
            cause,
            limit_seconds,
        })
    }
}

impl std::fmt::Display for LeaseClose {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.cause {
            LeaseCause::Idle => write!(
                f,
                "the daemon closed the connection after {} s without input from this client, \
                 including while a reply was pending; retry on a new connection, and narrow an \
                 operation whose reply takes longer",
                self.limit_seconds
            ),
            LeaseCause::MaxAge => write!(
                f,
                "the daemon closed the connection at its maximum age of {} s; retry on a new \
                 connection",
                self.limit_seconds
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lease_close_reason_round_trips_through_a_remote_exception_message() {
        for cause in [LeaseCause::Idle, LeaseCause::MaxAge] {
            let close = LeaseClose {
                cause,
                limit_seconds: 60,
            };
            let carried = format!("remote exception: {}", close.reason());
            assert_eq!(LeaseClose::parse(&carried), Some(close));
        }
        assert_eq!(LeaseClose::parse("Peer disconnected."), None);
        assert_eq!(
            LeaseClose::parse("connection lease closed: cause=other limit_seconds=1"),
            None
        );
    }
}
