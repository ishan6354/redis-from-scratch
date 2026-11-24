package resources;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

public class CountingInputStream extends FilterInputStream {
    private long count = 0;
    public CountingInputStream(InputStream input) {
        super(input);
    }

    @Override
    public int read() throws IOException {
        int b = super.read();

        if (b != -1) {
            count++;
        }

        return b;
    }

    @Override
    public int read(byte[] b, int off, int len) throws IOException {
        int bytesRead = super.read(b, off, len);

        if (bytesRead > 0) {
            count += bytesRead;
        }

        return bytesRead;
    }

    public long getCount() {
        return count;
    }
}
