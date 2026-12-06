%% The NIF module weida_core waits on for a link's deliveries (not API):
%% weida_amqp_nif, but for the results given back to the link. A link has
%% one place for them, and both its streams take from it: its events
%% (weida_amqp:link_next_event/2, link_events_deliver/2) and its deliveries
%% (link_next_delivery/2, link_deliver/2). A result is kept in the events'
%% form, so a delivery a stopped delivery process gave back is the next
%% event's too, and a kept event that is no delivery is skipped by a take of
%% deliveries, as weida_amqp_link_next_delivery skips it.
-module(weida_amqp_deliveries).

-export([select/3, select_cancel/2, keep/2, take_kept/1, drop/1]).

select(H, Ref, TakesKept) -> weida_amqp_nif:select(H, Ref, TakesKept).

select_cancel(H, Ref) -> weida_amqp_nif:select_cancel(H, Ref).

drop(H) -> weida_amqp_nif:drop(H).

keep(H, {ok, #{payload := _} = Delivery}) ->
    weida_amqp_nif:keep(H, {ok, #{kind => delivery, delivery => Delivery}});
keep(H, Result) ->
    weida_amqp_nif:keep(H, Result).

take_kept(H) ->
    case weida_amqp_nif:take_kept(H) of
        {ok, {ok, #{kind := delivery, delivery := Delivery}}} -> {ok, {ok, Delivery}};
        {ok, {ok, #{kind := _}}} -> take_kept(H);
        Other -> Other
    end.
