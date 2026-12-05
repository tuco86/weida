//! The value conventions of docs/c/README.md R7: counts, durations,
//! optionals, enumerations, and the builder handle every configuration is.

use std::ffi::c_int;
use std::sync::Mutex;
use std::time::Duration;

use crate::error::{EINVAL, fail_abi};

/// `-EINVAL` for an enumeration argument outside its constants.
pub fn invalid_enum() -> c_int {
    fail_abi(EINVAL, c"an enumeration argument was out of range")
}

/// `-EINVAL` for a numeric argument outside its range.
pub fn out_of_range() -> c_int {
    fail_abi(EINVAL, c"an argument was out of range")
}

/// An enumeration whose constants are its wire values.
pub fn wire<T>(v: c_int, from: fn(u64) -> Option<T>) -> Result<T, c_int> {
    let v = u64::try_from(v).map_err(|_| invalid_enum())?;
    from(v).ok_or_else(invalid_enum)
}

/// A count in (R7): above `usize::MAX` it becomes `usize::MAX`.
pub fn count(v: u64) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

/// A duration in (R7), in milliseconds.
pub fn ms(v: u64) -> Duration {
    Duration::from_millis(v)
}

/// An optional value in (R7): negative is `None`.
pub fn optional(v: i64) -> Option<u64> {
    u64::try_from(v).ok()
}

/// A builder handle: a configuration value under a mutex.
pub trait Builder {
    type Value: Clone;
    fn cell(&self) -> &Mutex<Self::Value>;

    /// A copy of the value, taken by the call that hands it on.
    fn get(&self) -> Self::Value {
        self.cell()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_saturate_and_optionals_drop_negatives() {
        assert_eq!(count(7), 7);
        assert_eq!(optional(-1), None);
        assert_eq!(optional(0), Some(0));
        assert_eq!(ms(1500), Duration::from_millis(1500));
    }

    #[test]
    fn an_enumeration_takes_its_wire_values_only() {
        let from = |v: u64| (v < 3).then_some(v);
        assert_eq!(wire(2, from), Ok(2));
        assert_eq!(wire(3, from), Err(-EINVAL));
        assert_eq!(wire(-1, from), Err(-EINVAL));
    }

    struct Cell(Mutex<u32>);

    impl Builder for Cell {
        type Value = u32;
        fn cell(&self) -> &Mutex<u32> {
            &self.0
        }
    }

    #[test]
    fn a_builder_hands_on_a_copy() {
        let cell = Cell(Mutex::new(4));
        assert_eq!(cell.get(), 4);
        *cell.0.lock().expect("unpoisoned") = 5;
        assert_eq!(cell.get(), 5);
    }
}
