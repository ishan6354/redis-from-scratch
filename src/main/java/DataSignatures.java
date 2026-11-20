import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class DataSignatures {
    public static final Map<String,String> cache = new ConcurrentHashMap<>();
    public static final Map<String, List<String>> listKeys = new ConcurrentHashMap<>();
    public static final Map<String, List<StreamEntry>> streams = new ConcurrentHashMap<>();
}

