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
    public static Map<String, SortedSetEntries> sortedSets =
            new ConcurrentHashMap<>();
    public static Map<String, ACLUser> users = new ConcurrentHashMap<>();
    static {
        ACLUser defaultUser = new ACLUser();
        defaultUser.enabled = true;
        defaultUser.allowedCommands.add("@all");
        defaultUser.allowedKeys.add("*");
        defaultUser.nopass = false;
        users.put("default", defaultUser);
    }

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
    }

    public static void unsubscribe(OutputStream client, String channel) {

        Set<OutputStream> clients = subscriptions.get(channel);

        if (clients != null) {
            clients.remove(client);

            if (clients.isEmpty()) {
                subscriptions.remove(channel, clients);
            }
        }

        Set<String> channels = clientSubscriptions.get(client);

        if (channels != null) {
            channels.remove(channel);

            if (channels.isEmpty()) {
                clientSubscriptions.remove(client, channels);
            }
        }
    }
}
