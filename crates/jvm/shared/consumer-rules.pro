# The consumer R8/ProGuard rules of every weida AAR: maven.sh puts this file,
# with a package's own src/main/consumer-rules.pro after it, into each AAR as
# proguard.txt, which an app's minified build applies (README.md,
# "Publishing").

# weida-jvm-core's loader finds weida-native-full by its class name and calls
# its version() and libraryPath() by reflection (Loader.FULL).
-keep class io.github.tuco86.weida.nativefull.NativeFull { public static *; }

# A JNI library binds each native by its class's and its own name
# (Java_io_github_tuco86_weida_Native_runtimeOwned).
-keepclasseswithmembernames,includedescriptorclasses class io.github.tuco86.weida.** { native <methods>; }

# A JNI library's glue finds its package's exception class by name and makes
# it with a constructor of a fixed signature (glue_init, throw_error).
-keep class * extends io.github.tuco86.weida.core.NativeException { <init>(...); }
