// What `../native.js` is when lib/ is loaded from this directory, which only
// the tests in test/ do: a stand-in for a package's addon, with no library
// and no waiter thread. A package's lib/shared/ copies resolve `../native.js`
// to the package's own addon instead.
const native = {
  AGAIN: Object.freeze({}),
  /** Every descriptor watched, in order. */
  watched: [],
  /** Every handle dropped, in order. */
  dropped: [],
  /** Reports `fd` readable on the next microtask, as the waiter thread
   * would once it is. */
  watch(fd, ready) {
    native.watched.push(fd);
    queueMicrotask(ready);
    return native.watched.length;
  },
  unwatch() {},
  drop(handle) {
    native.dropped.push(handle);
  },
  error(code) {
    const error = new Error(`status ${code}`);
    error.errno = code;
    return error;
  },
};

export default native;
