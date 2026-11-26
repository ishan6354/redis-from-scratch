package storage;

import java.util.Map;

public record StreamEntry(String id, Map<String, String> fields) {}