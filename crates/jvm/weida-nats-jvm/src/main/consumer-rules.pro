# What weida-nats-jvm's JNI glue finds by name beyond its exception, which
# crates/jvm/shared/consumer-rules.pro keeps: the classes it copies a
# library value into, made with a constructor of a fixed signature
# (glue_init in src/main/c/weida_nats_jni.c).
-keep class io.github.tuco86.weida.nats.Message { <init>(...); }
-keep class io.github.tuco86.weida.nats.RemoteInfo { <init>(...); }
-keep class io.github.tuco86.weida.nats.State { <init>(...); }
-keep class io.github.tuco86.weida.nats.Refusal { <init>(...); }
