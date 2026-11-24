package utils;

import java.io.*;

public class CountingInputStream extends FilterInputStream {
    private long count;

    public CountingInputStream(InputStream input) {
        super(input);
    }

    @Override
    public int read() throws IOException {
        int b = super.read();
        if (b != -1) count++;
        return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        int n = super.read(b, off, len);
        if (n > 0) count += n;
        return n;
    }

    public long getCount() {
        return count;
    }
}