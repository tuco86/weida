package net.doodleshnookie.weida.http;

/**
 * Response statuses. A status is three digits, 100 to 999, and a plain
 * {@code int} wherever one is taken, as
 * {@code java.net.http.HttpResponse.statusCode()} gives it. Six are named
 * here, the library's constants; any other code is a status too. The three
 * classifications are the library's, and each refuses a code outside 100 to
 * 999 with kind {@code "ProtocolError"}, as {@link #check} does.
 */
public final class Status {
    private Status() {}

    public static final int OK = (int) Http.constant("WEIDA_HTTP_STATUS_OK");
    public static final int NO_CONTENT = (int) Http.constant("WEIDA_HTTP_STATUS_NO_CONTENT");
    public static final int BAD_REQUEST = (int) Http.constant("WEIDA_HTTP_STATUS_BAD_REQUEST");
    public static final int NOT_FOUND = (int) Http.constant("WEIDA_HTTP_STATUS_NOT_FOUND");
    public static final int INTERNAL_SERVER_ERROR = (int) Http.constant("WEIDA_HTTP_STATUS_INTERNAL_SERVER_ERROR");
    public static final int NOT_IMPLEMENTED = (int) Http.constant("WEIDA_HTTP_STATUS_NOT_IMPLEMENTED");

    /** {@code code}, or kind {@code "ProtocolError"} outside 100 to 999, as the library's {@code Status::new} refuses it. */
    public static int check(int code) {
        if (code < 100 || code > 999) {
            throw HttpException.of(HttpException.Code.PROTOCOL, "status " + code + " is not three digits");
        }
        return code;
    }

    /** 1xx. */
    public static boolean isInformational(int code) {
        return Native.statusIsInformational(check(code));
    }

    /** 2xx. */
    public static boolean isSuccess(int code) {
        return Native.statusIsSuccess(check(code));
    }

    /** 3xx. */
    public static boolean isRedirection(int code) {
        return Native.statusIsRedirection(check(code));
    }
}
