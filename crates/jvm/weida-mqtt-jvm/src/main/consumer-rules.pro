# What weida-mqtt-jvm's JNI glue finds by name beyond its exception, which
# crates/jvm/shared/consumer-rules.pro keeps: the classes it copies a
# library value into, made with a constructor of a fixed signature
# (glue_init in src/main/c/weida_mqtt_jni.c).
-keep class net.doodleshnookie.weida.mqtt.Delivery { <init>(...); }
-keep class net.doodleshnookie.weida.mqtt.Taken { <init>(...); }
-keep class net.doodleshnookie.weida.mqtt.SubscriptionRecord { <init>(...); }
-keep class net.doodleshnookie.weida.mqtt.ServerLimits { <init>(...); }
