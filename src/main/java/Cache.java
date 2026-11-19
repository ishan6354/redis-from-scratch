import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Cache {
    public static final HashMap<String,String> cache = new HashMap<>();
    public static final Map<String, List<String>> listKeys = new ConcurrentHashMap<>();
}

