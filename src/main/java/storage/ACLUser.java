package storage;

import java.util.HashSet;
import java.util.Set;

public class ACLUser {
    public boolean enabled;
    public boolean nopass;
    public Set<String> passwords;
}