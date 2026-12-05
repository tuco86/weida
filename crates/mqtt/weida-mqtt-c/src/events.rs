//! The event stream of a connection: `Events` as a try handle, and its
//! `Event` (docs/c/mqtt.md, "Events"; R3a, R5, R11).

use std::ffi::{c_char, c_int};
use std::sync::Mutex;

use weida_c_core::{
    Abi, CText, Lent, Reactor, Tried, borrow, guard, guard_or, guard_ptr, guard_void, into_handle,
    out_ptr, release, text_out, write_out,
};
use weida_mqtt_rs::{Delivery, Error, Event, Events};

use crate::error::Mqtt;
use crate::message::weida_mqtt_delivery;
use crate::values::completion_wire;

/// `Event::Disconnected`: the connection ended, with the reason. Always the
/// last event of a connection.
pub const WEIDA_MQTT_EVENT_DISCONNECTED: c_int = 0;
/// `Event::Delivered`: the server delivered a message. At QoS 1 and 2 the
/// acknowledgement was sent once the event was queued, so this is a delivery
/// and dropping it loses the message.
pub const WEIDA_MQTT_EVENT_DELIVERED: c_int = 1;
/// `Event::Completed`: an exchange that outlived the connection it started
/// on completed.
pub const WEIDA_MQTT_EVENT_COMPLETED: c_int = 2;
/// `Event::Abandoned`: a message the session held from an earlier
/// connection was given up on and will not be sent.
pub const WEIDA_MQTT_EVENT_ABANDONED: c_int = 3;
/// An event this library version does not know (`Event` is non-exhaustive).
pub const WEIDA_MQTT_EVENT_UNKNOWN: c_int = -1;

/// The events of one connection (`Events`): a try handle (R3a), usable from
/// any thread; concurrent callers serialise on its lock, and a try that
/// gives up leaves the take in flight, so nothing it received is lost.
/// Taking an event is what makes room for the next: the connection stops
/// reading its socket while `incoming_queue` events or `incoming_queue_bytes`
/// bytes wait here, and nothing else stops.
pub struct weida_mqtt_events {
    tried: Tried<Lent<Events, Option<Event>>, Mqtt>,
    _reactor: Reactor,
}

impl weida_mqtt_events {
    pub(crate) fn new(events: Events, reactor: Reactor) -> weida_mqtt_events {
        weida_mqtt_events {
            tried: Tried::new(Lent::new(events)),
            _reactor: reactor,
        }
    }
}

/// The readiness descriptor (R11): readable from a wake until a try returns
/// `-WEIDA_MQTT_EAGAIN`. It is raised once when first asked for, so an event
/// that arrived before the first try is not missed: that first try may find
/// nothing (`-WEIDA_MQTT_EAGAIN`), which is the stale wake R11 allows.
///
/// # Safety
///
/// `e` is NULL or live events; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_events_fd(e: *const weida_mqtt_events, out: *mut i64) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        let fd = e.tried.fd()?;
        // A take that has not started registers no waker, so a first try is
        // what starts it.
        e.tried.wake();
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, fd) };
        Ok(0)
    })
}

/// Takes the next event (`Events::next`, try R3a) within `timeout_ms` (R4)
/// and writes it to `out`: 0 and the event, or 0 and NULL once the
/// connection task has finished and every event was taken.
/// `-WEIDA_MQTT_EAGAIN` when none came, `-WEIDA_MQTT_ECLOSED` once the
/// handle was dropped. Release an event with `weida_mqtt_event_drop`.
///
/// # Safety
///
/// `e` is NULL or live events; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_events_next(
    e: *const weida_mqtt_events,
    timeout_ms: i64,
    out: *mut *mut weida_mqtt_event,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        let next = e.tried.attempt(timeout_ms, |lent, cx| {
            lent.poll_take(cx, |mut events| {
                Box::pin(async move {
                    let next = events.next().await;
                    (events, next)
                })
            })
        })?;
        let handle = next.map_or(std::ptr::null_mut(), |event| {
            into_handle(weida_mqtt_event::new(event))
        });
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, handle) };
        Ok(0)
    })
}

/// Releases the events: the connection's event queue is closed as in Rust
/// when `Events` is dropped, and a wait on it returns
/// `-WEIDA_MQTT_ECLOSED`. NULL does nothing.
///
/// # Safety
///
/// `e` is NULL or live events, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_events_drop(e: *mut weida_mqtt_events) {
    guard_void(|| {
        // SAFETY: forwarded from this function's contract.
        if let Some(e) = unsafe { release(e) } {
            drop(e.tried.close());
        }
    });
}

/// What an error event carries, kept as the values the getters return: the
/// library's code, the reason code, the OS error and the text.
struct Failure {
    code: c_int,
    reason: c_int,
    os_code: c_int,
    message: CText,
}

impl Failure {
    fn new(error: &Error) -> Failure {
        Failure {
            code: Mqtt::code(error),
            reason: error.reason_code().map_or(-1, c_int::from),
            os_code: match error {
                Error::Io(io) => io.raw_os_error().unwrap_or(0),
                _ => 0,
            },
            message: CText::new(error.to_string()),
        }
    }
}

/// One event of a connection (`Event`), read only.
pub struct weida_mqtt_event {
    kind: c_int,
    delivery: Mutex<Option<Delivery>>,
    packet_id: u16,
    completion: (c_int, c_int),
    failure: Option<Failure>,
}

impl weida_mqtt_event {
    fn new(event: Event) -> weida_mqtt_event {
        let mut out = weida_mqtt_event {
            kind: WEIDA_MQTT_EVENT_UNKNOWN,
            delivery: Mutex::new(None),
            packet_id: 0,
            completion: (-1, -1),
            failure: None,
        };
        match event {
            Event::Disconnected(error) => {
                out.kind = WEIDA_MQTT_EVENT_DISCONNECTED;
                out.failure = Some(Failure::new(&error));
            }
            Event::Delivered(delivery) => {
                out.kind = WEIDA_MQTT_EVENT_DELIVERED;
                out.delivery = Mutex::new(Some(delivery));
            }
            Event::Completed {
                packet_id,
                completion,
            } => {
                out.kind = WEIDA_MQTT_EVENT_COMPLETED;
                out.packet_id = packet_id;
                out.completion = completion_wire(completion);
            }
            Event::Abandoned { packet_id, error } => {
                out.kind = WEIDA_MQTT_EVENT_ABANDONED;
                out.packet_id = packet_id;
                out.failure = Some(Failure::new(&error));
            }
            // `Event` is non-exhaustive: a kind a later version adds reads as
            // unknown, with nothing else to read.
            _ => {}
        }
        out
    }
}

/// The event's kind, a `WEIDA_MQTT_EVENT_*` constant; -1
/// (`WEIDA_MQTT_EVENT_UNKNOWN`) for NULL.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_kind(e: *const weida_mqtt_event) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(WEIDA_MQTT_EVENT_UNKNOWN, || {
        unsafe { borrow(e) }.map_or(WEIDA_MQTT_EVENT_UNKNOWN, |e| e.kind)
    })
}

/// Takes the delivery of a `WEIDA_MQTT_EVENT_DELIVERED` event as a new
/// `weida_mqtt_delivery` (R6 style): the first call succeeds, a later one
/// is `-WEIDA_MQTT_ECLOSED`; `-WEIDA_MQTT_EINVAL` for any other kind.
/// Release the delivery with `weida_mqtt_delivery_drop`.
///
/// # Safety
///
/// `e` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_take_delivery(
    e: *const weida_mqtt_event,
    out: *mut *mut weida_mqtt_delivery,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        if e.kind != WEIDA_MQTT_EVENT_DELIVERED {
            return Err(weida_c_core::fail_abi(
                weida_c_core::EINVAL,
                c"the event is not a delivery",
            ));
        }
        let delivery = e
            .delivery
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
            .ok_or_else(weida_c_core::closed)?;
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, into_handle(weida_mqtt_delivery::new(delivery))) };
        Ok(0)
    })
}

/// The original Packet Identifier of a `WEIDA_MQTT_EVENT_COMPLETED` or
/// `WEIDA_MQTT_EVENT_ABANDONED` event: 1 and `*out`, 0 for another kind.
///
/// # Safety
///
/// `e` is NULL or a live event; `out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_packet_id(
    e: *const weida_mqtt_event,
    out: *mut u16,
) -> c_int {
    guard(|| {
        let out = out_ptr(out)?;
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        if e.kind != WEIDA_MQTT_EVENT_COMPLETED && e.kind != WEIDA_MQTT_EVENT_ABANDONED {
            return Ok(0);
        }
        // SAFETY: `out` passed `out_ptr`.
        unsafe { write_out(out, e.packet_id) };
        Ok(1)
    })
}

/// What the hop certified for a `WEIDA_MQTT_EVENT_COMPLETED` event: the
/// `WEIDA_MQTT_COMPLETION_*` kind in `*out_kind` and the reason code of the
/// hop in `*out_reason` (-1 when it sent none), as a publish op yields them.
/// 1 for a completed event, 0 for another kind.
///
/// # Safety
///
/// `e` is NULL or a live event; `out_kind` and `out_reason` are NULL or
/// writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_completion(
    e: *const weida_mqtt_event,
    out_kind: *mut c_int,
    out_reason: *mut c_int,
) -> c_int {
    guard(|| {
        let (out_kind, out_reason) = (out_ptr(out_kind)?, out_ptr(out_reason)?);
        // SAFETY: forwarded from this function's contract.
        let e = unsafe { borrow(e) }?;
        if e.kind != WEIDA_MQTT_EVENT_COMPLETED {
            return Ok(0);
        }
        // SAFETY: both passed `out_ptr`.
        unsafe {
            write_out(out_kind, e.completion.0);
            write_out(out_reason, e.completion.1);
        }
        Ok(1)
    })
}

/// The `WEIDA_MQTT_E*` code (positive) of the error of a
/// `WEIDA_MQTT_EVENT_DISCONNECTED` or `WEIDA_MQTT_EVENT_ABANDONED` event;
/// 0 for another kind and for NULL. A server DISCONNECT arrives as
/// `WEIDA_MQTT_ESERVER_DISCONNECTED` with its code in
/// `weida_mqtt_event_error_reason`.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_error_code(e: *const weida_mqtt_event) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(e) }.map_or(0, |e| e.failure.as_ref().map_or(0, |f| f.code))
    })
}

/// The MQTT reason code of the event's error (`Error::reason_code`); -1
/// when it carries none or for another kind.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_error_reason(e: *const weida_mqtt_event) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(-1, || {
        unsafe { borrow(e) }.map_or(-1, |e| e.failure.as_ref().map_or(-1, |f| f.reason))
    })
}

/// The raw OS error of the event's error when it was a failed transport
/// (`WEIDA_MQTT_EIO`) that carried one, otherwise 0.
///
/// # Safety
///
/// `e` is NULL or a live event.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_error_os_code(e: *const weida_mqtt_event) -> c_int {
    // SAFETY: forwarded from this function's contract.
    guard_or(0, || {
        unsafe { borrow(e) }.map_or(0, |e| e.failure.as_ref().map_or(0, |f| f.os_code))
    })
}

/// The `Display` text of the event's error (R7 string getter); NULL for a
/// kind that carries none.
///
/// # Safety
///
/// `e` is NULL or a live event; `len_out` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_error_message(
    e: *const weida_mqtt_event,
    len_out: *mut usize,
) -> *const c_char {
    guard_ptr(|| {
        // SAFETY: forwarded from this function's contract.
        let Ok(e) = (unsafe { borrow(e) }) else {
            return std::ptr::null();
        };
        // SAFETY: forwarded from this function's contract; the text lives as
        // long as the handle.
        unsafe { text_out(e.failure.as_ref().map(|f| &f.message), len_out) }
    })
}

/// Releases an event. NULL does nothing.
///
/// # Safety
///
/// `e` is NULL or a live event, dropped at most once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn weida_mqtt_event_drop(e: *mut weida_mqtt_event) {
    // SAFETY: forwarded from this function's contract.
    guard_void(|| drop(unsafe { release(e) }));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::{WEIDA_MQTT_ESERVER_DISCONNECTED, WEIDA_MQTT_ETIMEOUT};
    use crate::machinery::{WEIDA_MQTT_ECLOSED, WEIDA_MQTT_EINVAL};
    use crate::values::{
        WEIDA_MQTT_COMPLETION_ACKNOWLEDGED, WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER,
    };
    use weida_mqtt_codec::PubackReasonCode;
    use weida_mqtt_rs::{Completion, DeliveryProperties, DisconnectReasonCode, QoS};

    fn event(event: Event) -> *mut weida_mqtt_event {
        into_handle(weida_mqtt_event::new(event))
    }

    #[test]
    fn a_disconnect_carries_the_servers_code_as_a_named_error() {
        let e = event(Event::Disconnected(Error::ServerDisconnected(
            DisconnectReasonCode::SessionTakenOver,
        )));
        let mut len = 0usize;
        let mut id = 0u16;
        // SAFETY: a live event and writable out-parameters.
        unsafe {
            assert_eq!(weida_mqtt_event_kind(e), WEIDA_MQTT_EVENT_DISCONNECTED);
            assert_eq!(
                weida_mqtt_event_error_code(e),
                WEIDA_MQTT_ESERVER_DISCONNECTED
            );
            assert_eq!(
                weida_mqtt_event_error_reason(e),
                WEIDA_MQTT_DISCONNECT_SESSION_TAKEN_OVER
            );
            let text = weida_mqtt_event_error_message(e, &mut len);
            let text = std::slice::from_raw_parts(text.cast::<u8>(), len);
            assert!(std::str::from_utf8(text).expect("UTF-8").contains("0x8E"));
            assert_eq!(weida_mqtt_event_packet_id(e, &mut id), 0);
            weida_mqtt_event_drop(e);
        }
    }

    #[test]
    fn a_completed_exchange_reads_back_its_id_and_what_the_hop_certified() {
        let e = event(Event::Completed {
            packet_id: 12,
            completion: Completion::Acknowledged(PubackReasonCode::NoMatchingSubscribers),
        });
        let (mut id, mut kind, mut reason) = (0u16, 0, 0);
        // SAFETY: a live event and writable out-parameters.
        unsafe {
            assert_eq!(weida_mqtt_event_packet_id(e, &mut id), 1);
            assert_eq!(id, 12);
            assert_eq!(weida_mqtt_event_completion(e, &mut kind, &mut reason), 1);
            assert_eq!((kind, reason), (WEIDA_MQTT_COMPLETION_ACKNOWLEDGED, 0x10));
            assert_eq!(weida_mqtt_event_error_code(e), 0);
            assert_eq!(weida_mqtt_event_error_reason(e), -1);
            weida_mqtt_event_drop(e);
        }
    }

    #[test]
    fn an_abandoned_message_names_why_it_was_given_up() {
        let e = event(Event::Abandoned {
            packet_id: 3,
            error: Error::Timeout("write"),
        });
        // SAFETY: a live event.
        unsafe {
            assert_eq!(weida_mqtt_event_kind(e), WEIDA_MQTT_EVENT_ABANDONED);
            assert_eq!(weida_mqtt_event_error_code(e), WEIDA_MQTT_ETIMEOUT);
            weida_mqtt_event_drop(e);
        }
    }

    #[test]
    fn a_delivery_is_taken_once() {
        let e = event(Event::Delivered(Delivery {
            topic: "t".into(),
            payload: b"x".to_vec(),
            qos: QoS::AtMostOnce,
            retain: false,
            dup: false,
            packet_id: None,
            properties: DeliveryProperties::default(),
        }));
        let other = event(Event::Disconnected(Error::ConnectionClosed));
        let mut d = std::ptr::null_mut();
        // SAFETY: live events and a writable out-parameter.
        unsafe {
            assert_eq!(weida_mqtt_event_take_delivery(e, &mut d), 0);
            assert!(!d.is_null());
            crate::message::weida_mqtt_delivery_drop(d);
            assert_eq!(
                weida_mqtt_event_take_delivery(e, &mut d),
                -WEIDA_MQTT_ECLOSED
            );
            assert_eq!(
                weida_mqtt_event_take_delivery(other, &mut d),
                -WEIDA_MQTT_EINVAL
            );
            weida_mqtt_event_drop(e);
            weida_mqtt_event_drop(other);
        }
    }
}
