package org.freequantdb.interfaces.http;

import jakarta.servlet.ReadListener;
import jakarta.servlet.ServletInputStream;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletRequestWrapper;

import java.io.ByteArrayInputStream;
import java.io.IOException;

/** Bound chunked JSON too, before either MVC or the action adapter can dispatch a mutation. */
final class BoundedRequest extends HttpServletRequestWrapper {
    private static final int LIMIT = 2 * 1024 * 1024;
    private final ServletInputStream stream;

    static HttpServletRequest check(HttpServletRequest request) throws IOException {
        if (!"POST".equals(request.getMethod())) return request;
        long length = request.getContentLengthLong();
        if (length > LIMIT) return null;
        if (length >= 0) return request;
        byte[] body = request.getInputStream().readNBytes(LIMIT + 1);
        return body.length > LIMIT ? null : new BoundedRequest(request, body);
    }

    private BoundedRequest(HttpServletRequest request, byte[] body) {
        super(request);
        var input = new ByteArrayInputStream(body);
        stream = new ServletInputStream() {
            @Override public int read() { return input.read(); }
            @Override public int read(byte[] b, int off, int len) { return input.read(b, off, len); }
            @Override public boolean isFinished() { return input.available() == 0; }
            @Override public boolean isReady() { return true; }
            @Override public void setReadListener(ReadListener listener) { throw new UnsupportedOperationException(); }
        };
    }

    @Override public ServletInputStream getInputStream() { return stream; }
}
