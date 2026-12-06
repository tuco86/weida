/*
 * The handle resource and waiting on it (shared.h; crates/beam/shared/README.md,
 * "Waiting"). No NIF call blocks a scheduler: every C call passes timeout 0,
 * and a process that has to wait does so in weida_core's `receive`.
 *
 * select/3 queues the calling process in the handle's FIFO of waiters. The
 * head of the FIFO is selected with enif_select_read on a duplicate of the
 * handle's descriptor and receives {select, H, Ref, ready_input};
 * select_cancel/2 removes a waiter, and a removed head hands the selection
 * to the next one, which is notified at once while the descriptor is still
 * readable (R11). The duplicate is the VM's own: it closes in the `stop`
 * callback, independent of when the C handle drops its descriptor. It is
 * stopped as soon as the FIFO is empty, so an idle handle holds no select
 * relation and its resource is destructed like any other. Each waiter is
 * monitored; a waiter that dies leaves the FIFO in the `down` callback.
 *
 * A result a process took but could not hand on goes back to the handle
 * (keep/2), the next result for take_kept/1. No descriptor turns readable for
 * it, so keep/2 wakes every waiter that takes kept results (select/3 with
 * true) at once, and select/3 of such a waiter answers `ready` instead of
 * queueing while one is kept: both under the handle's mutex, so a take that
 * looked before the result came back and watches after it was kept still
 * sees it.
 *
 * A handle's attachment (attach/2) is a term that lives as long as the
 * handle, and the handles it names at its top level (the term itself, or an
 * element of a tuple or a list) are dropped with it: by drop/1, a consuming
 * function, or the destructor. A package ties a handle's lifetime to
 * another's so (mqtt's authentication queue to its connect op, then to its
 * client), and reads the attachment back with attached/1. An attachment
 * that names its own handle's owner is a cycle the collector never frees.
 */
#include "glue.h"

#include <fcntl.h>
#include <string.h>
#include <unistd.h>

struct waiter {
    struct waiter *next;
    ErlNifPid pid;
    ErlNifMonitor mon;
    ErlNifEnv *env; /* holds `ref` */
    ERL_NIF_TERM ref;
    bool takes_kept;
};

struct kept {
    struct kept *next;
    ErlNifEnv *env; /* holds `item` */
    ERL_NIF_TERM item;
};

static ErlNifResourceType *HANDLE;
static ERL_NIF_TERM A_select, A_ready_input, A_weida_closed, A_select_failed;

#define SELECT_FAILED (-1000)

/* ---- handles ---- */

bool new_handle(ErlNifEnv *env, int kind, void *ptr, ERL_NIF_TERM *out) {
    struct handle *h = enif_alloc_resource(HANDLE, sizeof *h);
    if (!h) {
        kind_drop(kind, ptr);
        return false;
    }
    h->kind = kind;
    h->ptr = ptr;
    h->ev = -1;
    h->head = h->tail = NULL;
    h->kept = NULL;
    h->att_env = NULL;
    h->mu = enif_mutex_create("weida_handle");
    if (!h->mu) {
        enif_release_resource(h); /* the destructor drops `ptr` */
        return false;
    }
    *out = enif_make_resource(env, h);
    enif_release_resource(h);
    return true;
}

ERL_NIF_TERM ok_handle(ErlNifEnv *env, int kind, void *ptr) {
    ERL_NIF_TERM t;
    if (!new_handle(env, kind, ptr, &t))
        return enif_raise_exception(env, A_enomem);
    return ok_tuple(env, t);
}

struct handle *handle_arg(ErlNifEnv *env, ERL_NIF_TERM t, int kind) {
    struct handle *h = NULL;
    if (!enif_get_resource(env, t, HANDLE, (void **)&h))
        return NULL;
    if (kind >= 0 && h->kind != kind)
        return NULL;
    return h;
}

bool lock_live(struct handle *h) {
    enif_mutex_lock(h->mu);
    if (h->ptr)
        return true;
    enif_mutex_unlock(h->mu);
    return false;
}

void unlock(struct handle *h) {
    enif_mutex_unlock(h->mu);
}

/* Unlocks each distinct handle of `hs` below the address `limit` (all of
 * them for NULL). */
static void unlock_below(struct handle *const *hs, size_t n, const struct handle *limit) {
    for (size_t i = 0; i < n; i++) {
        if (!hs[i] || (limit && (uintptr_t)hs[i] >= (uintptr_t)limit))
            continue;
        bool seen = false;
        for (size_t j = 0; j < i && !seen; j++)
            seen = hs[j] == hs[i];
        if (!seen)
            enif_mutex_unlock(hs[i]->mu);
    }
}

bool lock_all(struct handle *const *hs, size_t n) {
    const struct handle *last = NULL;
    for (;;) {
        struct handle *next = NULL;
        for (size_t i = 0; i < n; i++)
            if (hs[i] && (!last || (uintptr_t)hs[i] > (uintptr_t)last) &&
                (!next || (uintptr_t)hs[i] < (uintptr_t)next))
                next = hs[i];
        if (!next)
            return true;
        enif_mutex_lock(next->mu);
        if (!next->ptr) {
            enif_mutex_unlock(next->mu);
            unlock_below(hs, n, next);
            return false;
        }
        last = next;
    }
}

void unlock_all(struct handle *const *hs, size_t n) {
    unlock_below(hs, n, NULL);
}

/* ---- waiting ---- */

static void free_waiter(struct waiter *w) {
    enif_free_env(w->env);
    enif_free(w);
}

/* Frees a list of kept results. Under no handle's mutex: a kept term may
 * hold the last reference to another handle, whose destructor then runs
 * here and drops its attachment's handles. */
static void free_kept(struct kept *k) {
    while (k) {
        struct kept *next = k->next;
        enif_free_env(k->env);
        enif_free(k);
        k = next;
    }
}

/* Selects the descriptor for the head waiter. Under `h->mu`, with a head;
 * the handle is live unless it is already selected. Returns 0, a negative
 * library code, or SELECT_FAILED. */
static int arm(ErlNifEnv *env, struct handle *h) {
    if (h->ev < 0) {
        int rc = 0;
        int64_t fd = -1;
        if (!kind_fd(h->kind, h->ptr, &rc, &fd))
            return SELECT_FAILED;
        if (rc < 0)
            return rc;
        int ev = fcntl((int)fd, F_DUPFD_CLOEXEC, 0);
        if (ev < 0)
            return SELECT_FAILED;
        h->ev = ev;
    }
    struct waiter *w = h->head;
    ERL_NIF_TERM msg = enif_make_tuple4(env, A_select, enif_make_resource(env, h),
                                        enif_make_copy(env, w->ref), A_ready_input);
    if (enif_select_read(env, (ErlNifEvent)h->ev, h, &w->pid, msg, NULL) < 0)
        return SELECT_FAILED;
    return 0;
}

/* Ends the selection: the `stop` callback closes the duplicate once the VM
 * no longer watches it. Under `h->mu`. */
static void disarm(ErlNifEnv *env, struct handle *h) {
    if (h->ev < 0)
        return;
    if (enif_select(env, (ErlNifEvent)h->ev, ERL_NIF_SELECT_STOP, h, NULL, A_undefined) < 0)
        close(h->ev); /* never selected: no stop callback will run */
    h->ev = -1;
}

/* Sends `w` {weida_closed, Ref} (`closing`) or its select notification and
 * frees it; `w` is out of the FIFO. Under `h->mu`. */
static void notify(ErlNifEnv *env, struct handle *h, struct waiter *w, bool closing) {
    ERL_NIF_TERM msg =
        closing ? enif_make_tuple2(w->env, A_weida_closed, w->ref)
                : enif_make_tuple4(w->env, A_select, enif_make_resource(w->env, h), w->ref,
                                   A_ready_input);
    enif_demonitor_process(env, h, &w->mon);
    enif_send(env, &w->pid, w->env, msg);
    free_waiter(w);
}

/* Notifies every waiter and empties the FIFO. Under `h->mu`. */
static void release_all(ErlNifEnv *env, struct handle *h, bool closing) {
    struct waiter *w = h->head;
    h->head = h->tail = NULL;
    while (w) {
        struct waiter *next = w->next;
        notify(env, h, w, closing);
        w = next;
    }
}

/* After the head left the FIFO: selects for the new head, or stops when
 * the FIFO is empty. A head that cannot be selected wakes every waiter, so
 * each retries and meets the failure itself. Under `h->mu`. */
static void advance(ErlNifEnv *env, struct handle *h) {
    if (h->head && h->ev >= 0) {
        enif_select(env, (ErlNifEvent)h->ev, ERL_NIF_SELECT_CANCEL | ERL_NIF_SELECT_READ, h, NULL,
                    A_undefined);
        if (arm(env, h) == 0)
            return;
    }
    release_all(env, h, false);
    disarm(env, h);
}

/* Unlinks `w` from the FIFO; returns whether it was the head. */
static bool unlink_waiter(struct handle *h, struct waiter *w) {
    struct waiter **pp = &h->head, *prev = NULL;
    while (*pp != w) {
        prev = *pp;
        pp = &(*pp)->next;
    }
    *pp = w->next;
    if (h->tail == w)
        h->tail = prev;
    return prev == NULL;
}

/* Wakes every waiter that takes kept results: a result was given back.
 * Under `h->mu`. */
static void wake_takers(ErlNifEnv *env, struct handle *h) {
    bool head_woken = false;
    struct waiter *w = h->head;
    while (w) {
        struct waiter *next = w->next;
        if (w->takes_kept) {
            head_woken |= unlink_waiter(h, w);
            notify(env, h, w, false);
        }
        w = next;
    }
    if (head_woken)
        advance(env, h);
}

/* Takes the pointer out of a handle and ends every wait on it: drop/1 and
 * the consuming functions (R6). Under `h->mu`; the caller frees the kept
 * results and drops the attachment once it unlocked (take_ptr). */
static void *detach(ErlNifEnv *env, struct handle *h) {
    void *p = h->ptr;
    h->ptr = NULL;
    release_all(env, h, true);
    disarm(env, h);
    return p;
}

/* Drops one handle an attachment names; any other term is left alone. */
static void drop_one(ErlNifEnv *env, ErlNifEnv *att_env, ERL_NIF_TERM t) {
    struct handle *o = handle_arg(att_env, t, -1);
    if (!o)
        return;
    void *p = take_ptr(env, o);
    if (p)
        kind_drop(o->kind, p);
}

/* Drops every handle the attachment `t` names at its top level and releases
 * its environment. Under no handle's mutex: it locks each handle it drops,
 * and releasing the environment may run the destructor of a handle only it
 * held. Allowed in a destructor, whose callback environment `env` is: every
 * call it leads to (enif_send, enif_demonitor_process, enif_select) takes a
 * process bound or callback environment. */
static void drop_attached(ErlNifEnv *env, ErlNifEnv *att_env, ERL_NIF_TERM t) {
    const ERL_NIF_TERM *elems;
    int arity = 0;
    ERL_NIF_TERM head, list = t;
    if (!att_env)
        return;
    if (enif_get_tuple(att_env, t, &arity, &elems)) {
        for (int i = 0; i < arity; i++)
            drop_one(env, att_env, elems[i]);
    } else if (enif_is_list(att_env, t)) {
        while (enif_get_list_cell(att_env, list, &head, &list))
            drop_one(env, att_env, head);
    } else {
        drop_one(env, att_env, t);
    }
    enif_free_env(att_env);
}

void *take_ptr(ErlNifEnv *env, struct handle *h) {
    enif_mutex_lock(h->mu);
    void *p = detach(env, h);
    struct kept *kept = h->kept;
    ErlNifEnv *att_env = h->att_env;
    ERL_NIF_TERM att = h->att;
    h->kept = NULL;
    h->att_env = NULL;
    enif_mutex_unlock(h->mu);
    free_kept(kept);
    drop_attached(env, att_env, att);
    return p;
}

static void handle_dtor(ErlNifEnv *env, void *obj) {
    struct handle *h = obj;
    while (h->head) {
        struct waiter *w = h->head;
        h->head = w->next;
        free_waiter(w);
    }
    free_kept(h->kept);
    if (h->ev >= 0)
        close(h->ev);
    if (h->ptr)
        kind_drop(h->kind, h->ptr);
    drop_attached(env, h->att_env, h->att);
    if (h->mu)
        enif_mutex_destroy(h->mu);
}

static void handle_stop(ErlNifEnv *env, void *obj, ErlNifEvent event, int is_direct_call) {
    (void)env;
    (void)obj;
    (void)is_direct_call;
    close((int)event);
}

static void handle_down(ErlNifEnv *env, void *obj, ErlNifPid *pid, ErlNifMonitor *mon) {
    (void)pid;
    struct handle *h = obj;
    enif_mutex_lock(h->mu);
    for (struct waiter *w = h->head; w; w = w->next) {
        if (enif_compare_monitors(&w->mon, mon) == 0) {
            bool was_head = unlink_waiter(h, w);
            free_waiter(w);
            if (was_head)
                advance(env, h);
            break;
        }
    }
    enif_mutex_unlock(h->mu);
}

bool open_handle_type(ErlNifEnv *env) {
    ErlNifResourceTypeInit init = {
        .dtor = handle_dtor,
        .stop = handle_stop,
        .down = handle_down,
    };
    HANDLE = enif_open_resource_type_x(env, "weida_handle", &init, ERL_NIF_RT_CREATE, NULL);
    A_select = atom(env, "select");
    A_ready_input = atom(env, "ready_input");
    A_weida_closed = atom(env, "weida_closed");
    A_select_failed = atom(env, "weida_select_failed");
    return HANDLE != NULL;
}

/* ---- the functions ---- */

/* drop(H) -> ok: releases a handle of any kind at once (R1); its pending
 * waits end with `closed`. Dropping twice does nothing. */
ERL_NIF_TERM shared_drop(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    void *p = take_ptr(env, h);
    if (p)
        kind_drop(h->kind, p);
    return A_ok;
}

/* select(H, Ref, TakesKept) -> ok | ready | {error, _}: queues the caller for
 * H's readiness; the head of the queue receives {select, H, Ref,
 * ready_input}. With TakesKept `true` the caller takes kept results: `ready`
 * when one is kept now (nothing queued), and a later keep/2 wakes it. */
ERL_NIF_TERM shared_select(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    int takes_kept = 0;
    if (!h || !kind_has_fd(h->kind) || !enif_is_ref(env, argv[1]) ||
        !get_bool(env, argv[2], &takes_kept))
        return enif_make_badarg(env);
    if (!lock_live(h))
        return closed(env);
    if (takes_kept && h->kept) {
        unlock(h);
        return A_ready;
    }
    struct waiter *w = enif_alloc(sizeof *w);
    if (!w) {
        unlock(h);
        return enif_raise_exception(env, A_enomem);
    }
    w->next = NULL;
    w->takes_kept = takes_kept;
    w->env = enif_alloc_env();
    w->ref = enif_make_copy(w->env, argv[1]);
    enif_self(env, &w->pid);
    if (enif_monitor_process(env, h, &w->pid, &w->mon) != 0) {
        unlock(h);
        free_waiter(w);
        return enif_make_badarg(env);
    }
    if (h->tail)
        h->tail->next = w;
    else
        h->head = w;
    h->tail = w;
    if (h->head == w) {
        int rc = arm(env, h);
        if (rc != 0) {
            h->head = h->tail = NULL;
            enif_demonitor_process(env, h, &w->mon);
            free_waiter(w);
            disarm(env, h);
            unlock(h);
            if (rc == SELECT_FAILED)
                return enif_raise_exception(env, A_select_failed);
            return fail(env, rc);
        }
    }
    unlock(h);
    return A_ok;
}

/* select_cancel(H, Ref) -> ok: leaves H's queue, after a notification or in
 * place of one. A late notification may still arrive. */
ERL_NIF_TERM shared_select_cancel(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h || !enif_is_ref(env, argv[1]))
        return enif_make_badarg(env);
    enif_mutex_lock(h->mu);
    for (struct waiter *w = h->head; w; w = w->next) {
        if (enif_is_identical(w->ref, argv[1])) {
            bool was_head = unlink_waiter(h, w);
            enif_demonitor_process(env, h, &w->mon);
            free_waiter(w);
            if (was_head)
                advance(env, h);
            break;
        }
    }
    enif_mutex_unlock(h->mu);
    return A_ok;
}

/* keep(H, Result) -> ok | {error, closed}: gives Result back to H, the next
 * one take_kept/1 returns, and wakes every waiter that takes kept results.
 * A dropped or consumed handle keeps nothing. */
ERL_NIF_TERM shared_keep(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    struct kept *k = enif_alloc(sizeof *k);
    if (!k)
        return enif_raise_exception(env, A_enomem);
    k->env = enif_alloc_env();
    k->item = enif_make_copy(k->env, argv[1]);
    if (!lock_live(h)) {
        enif_free_env(k->env);
        enif_free(k);
        return closed(env);
    }
    k->next = h->kept;
    h->kept = k;
    wake_takers(env, h);
    unlock(h);
    return A_ok;
}

/* take_kept(H) -> {ok, Result} | none: the result given back last, first. */
ERL_NIF_TERM shared_take_kept(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return A_none;
    struct kept *k = h->kept;
    if (!k) {
        unlock(h);
        return A_none;
    }
    h->kept = k->next;
    unlock(h);
    ERL_NIF_TERM item = enif_make_copy(env, k->item);
    enif_free_env(k->env);
    enif_free(k);
    return ok_tuple(env, item);
}

/* attach(H, Term) -> ok | {error, closed}: Term is H's attachment from now
 * on, in place of an earlier one, which is released as it is (its handles
 * not dropped). A dropped or consumed handle takes nothing. */
ERL_NIF_TERM shared_attach(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    ErlNifEnv *att_env = enif_alloc_env();
    if (!att_env)
        return enif_raise_exception(env, A_enomem);
    ERL_NIF_TERM att = enif_make_copy(att_env, argv[1]);
    if (!lock_live(h)) {
        enif_free_env(att_env);
        return closed(env);
    }
    ErlNifEnv *earlier = h->att_env;
    h->att_env = att_env;
    h->att = att;
    unlock(h);
    if (earlier)
        enif_free_env(earlier);
    return A_ok;
}

/* attached(H) -> {ok, Term} | none: H's attachment; none for a handle
 * without one, and once it was dropped or consumed. */
ERL_NIF_TERM shared_attached(ErlNifEnv *env, int argc UNUSED, const ERL_NIF_TERM argv[]) {
    struct handle *h = handle_arg(env, argv[0], -1);
    if (!h)
        return enif_make_badarg(env);
    if (!lock_live(h))
        return A_none;
    ERL_NIF_TERM v = h->att_env ? ok_tuple(env, enif_make_copy(env, h->att)) : A_none;
    unlock(h);
    return v;
}
