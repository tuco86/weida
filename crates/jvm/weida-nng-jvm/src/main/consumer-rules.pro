# What weida-nng-jvm's JNI glue finds by name beyond its exception, which
# crates/jvm/shared/consumer-rules.pro keeps: the classes it copies a
# library value into, made with a constructor of a fixed signature
# (glue_init in src/main/c/weida_nng_jni.c).
-keep class net.doodleshnookie.weida.nng.PipeInfo { <init>(...); }
-keep class net.doodleshnookie.weida.nng.Received { <init>(...); }
