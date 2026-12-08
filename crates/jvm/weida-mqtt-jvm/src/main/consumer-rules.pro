# What weida-mqtt-jvm's JNI glue finds by name beyond its exception, which
# crates/jvm/shared/consumer-rules.pro keeps: the classes it copies a
# library value into, made with a constructor of a fixed signature
# (glue_init in src/main/c/weida_mqtt_jni.c).
-keep class io.github.tuco86.weida.mqtt.Delivery { <init>(...); }
-keep class io.github.tuco86.weida.mqtt.Taken { <init>(...); }
-keep class io.github.tuco86.weida.mqtt.SubscriptionRecord { <init>(...); }
-keep class io.github.tuco86.weida.mqtt.ServerLimits { <init>(...); }
