//! The share of a forwarding table one subscriber may have forwarded
//! upstream (docs/c/zmq.md, "Subscriptions").

use weida_c_core::value::count;

/// `upstream_share`: how many distinct prefixes of a table of `capacity`
/// prefixes one subscriber may have forwarded upstream by
/// `weida_zmq_xpub_socket_recv_forwarded`, the table's capacity divided by
/// `WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR`, never less than
/// `WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR` and never more than the table itself.
/// Pure.
#[unsafe(no_mangle)]
pub extern "C" fn weida_zmq_upstream_share(capacity: u64) -> u64 {
    weida_zmq_rs::upstream_share(count(capacity)) as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::values::{WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR, WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR};

    #[test]
    fn a_share_is_an_eighth_of_the_table_between_the_floor_and_the_table() {
        assert_eq!(
            weida_zmq_upstream_share(1024),
            1024 / WEIDA_ZMQ_UPSTREAM_SHARE_DIVISOR
        );
        assert_eq!(weida_zmq_upstream_share(20), WEIDA_ZMQ_UPSTREAM_SHARE_FLOOR);
        assert_eq!(weida_zmq_upstream_share(1), 1, "never more than the table");
        assert_eq!(weida_zmq_upstream_share(0), 0);
        assert_eq!(
            weida_zmq_upstream_share(100_000),
            weida_zmq_rs::upstream_share(100_000) as u64
        );
    }
}
