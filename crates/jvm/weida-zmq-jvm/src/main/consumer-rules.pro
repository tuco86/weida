# What weida-zmq-jvm's JNI glue finds by name beyond its exception, which
# crates/jvm/shared/consumer-rules.pro keeps: the classes it copies a
# library value into, made with a constructor of a fixed signature
# (glue_init in src/main/c/weida_zmq_jni.c).
-keep class io.github.tuco86.weida.zmq.Peer { <init>(...); }
-keep class io.github.tuco86.weida.zmq.MonitorEvent { <init>(...); }
-keep class io.github.tuco86.weida.zmq.RoutingKey { <init>(...); }
-keep class io.github.tuco86.weida.zmq.ZapRequest { <init>(...); }
-keep class io.github.tuco86.weida.zmq.ZapReply { <init>(...); }
