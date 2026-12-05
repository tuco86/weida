# The consumer R8/ProGuard rules of every weida AAR: maven.sh puts this file,
# with a package's own src/main/consumer-rules.pro after it, into each AAR as
# proguard.txt, which an app's minified build applies (README.md,
# "Publishing").

# weida-jvm-core's loader finds weida-native-full by its class name and calls
# its version() and libraryPath() by reflection (Loader.FULL).
-keep class net.doodleshnookie.weida.nativefull.NativeFull { public static *; }

# A JNI library binds each native by its class's and its own name
# (Java_net_doodleshnookie_weida_Native_runtimeOwned).
-keepclasseswithmembernames,includedescriptorclasses class net.doodleshnookie.weida.** { native <methods>; }

# A JNI library's glue finds its package's exception class by name and makes
# it with a constructor of a fixed signature (glue_init, throw_error).
-keep class * extends net.doodleshnookie.weida.core.NativeException { <init>(...); }
