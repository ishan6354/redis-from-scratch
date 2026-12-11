package storage;

import java.util.HashSet;
import java.util.Set;

public class ACLUser {
    public boolean enabled = false;
    public boolean nopass = false;

    public Set<String> passwords = new HashSet<>();
    public Set<String> allowedCommands = new HashSet<>();
    public Set<String> allowedKeys = new HashSet<>();
}