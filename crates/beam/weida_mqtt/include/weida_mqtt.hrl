%% The constants of weida_mqtt for Erlang callers
%% (-include_lib("weida_mqtt/include/weida_mqtt.hrl")): the Python package's
%% six and the maxima of weida_mqtt.h. Every constant of the header is
%% weida_mqtt:constants/0 and weida_mqtt:constant/1 (from Elixir too);
%% weida_mqtt_values_tests holds these to it.
-ifndef(WEIDA_MQTT_HRL).
-define(WEIDA_MQTT_HRL, true).

%% The DISCONNECT that discards the Will, and the one that asks for it.
-define(WEIDA_MQTT_NORMAL_DISCONNECTION, 16#00).
-define(WEIDA_MQTT_DISCONNECT_WITH_WILL_MESSAGE, 16#04).
%% What a CONNECT that declares none means (3.1.2.11.3, 3.1.2.11.5).
-define(WEIDA_MQTT_DEFAULT_RECEIVE_MAXIMUM, 65535).
-define(WEIDA_MQTT_DEFAULT_TOPIC_ALIAS_MAXIMUM, 0).
%% The longest Topic Name or Filter in bytes (1.5.4).
-define(WEIDA_MQTT_MAX_TOPIC_BYTES, 65535).
%% The prefix of a Shared Subscription's filter (4.8.2).
-define(WEIDA_MQTT_SHARE_PREFIX, <<"$share/">>).
-define(WEIDA_MQTT_MAX_PACKET_SIZE, 268435460).
-define(WEIDA_MQTT_MAX_KEEP_ALIVE_MS, 65535000).
-define(WEIDA_MQTT_MAX_INTERVAL_MS, 4294967295000).
-define(WEIDA_MQTT_MAX_TIMEOUT_MS, 31536000000).

-endif.
