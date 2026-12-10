package storage;

import java.io.OutputStream;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

public class DataSignatures {
    public static final Map<String,String> cache = new ConcurrentHashMap<>();
    public static final Map<String, List<String>> listKeys = new ConcurrentHashMap<>();
    public static final Map<String, List<StreamEntry>> streams = new ConcurrentHashMap<>();
    public static Map<String, Long> keyVersions = new ConcurrentHashMap<>();

    public static void markModified(String key) {
        if (keyVersions.containsKey(key)) {
            keyVersions.put(key, keyVersions.get(key) + 1);
        } else {
            keyVersions.put(key, 1L);
        }
    }

    public static final Map<String, Set<OutputStream>> subscriptions =
            new ConcurrentHashMap<>();

    public static final Map<OutputStream, Set<String>> clientSubscriptions =
            new ConcurrentHashMap<>();

    public static void subscribe(OutputStream client, String channel) {

        subscriptions
                .computeIfAbsent(channel, k -> ConcurrentHashMap.newKeySet())
                .add(client);

        clientSubscriptions
                .computeIfAbsent(client, k -> ConcurrentHashMap.newKeySet())
                .add(channel);
    }}
