package utils;

import java.io.*;

public class CountingInputStream extends FilterInputStream {

    private long count;
    private long markCount;
    private boolean marked;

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

    @Override
    public long skip(long n) throws IOException {
        long skipped = super.skip(n);
        if (skipped > 0) count += skipped;
        return skipped;
    }

    @Override
    public synchronized void mark(int readlimit) {
        super.mark(readlimit);
        marked = markSupported();
        if (marked) markCount = count;
    }

    @Override
    public synchronized void reset() throws IOException {
        super.reset();
        if (marked) count = markCount;
    }

    public long getCount() {
        return count;
    }
}