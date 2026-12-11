package config;

public class PersistenceConfig {

    private static volatile String dir = "/app";
    private static volatile String dbfilename = "dump.rdb";

    private static volatile String appendonly = "no";
    private static volatile String appenddirname = "appendonlydir";
    private static volatile String appendfilename = "appendonly.aof";
    private static volatile String appendfsync = "everysec";

    private static volatile boolean replaying = false;

    private static String validate(String value, String name) {
        if (value == null || value.isBlank())
            throw new IllegalArgumentException(name + " cannot be null or blank");
        return value;
    }

    public static boolean isReplaying() {
        return replaying;
    }

    public static void setReplaying(boolean value) {
        replaying = value;
    }

    public static String getDir() {
        return dir;
    }

    public static void setDir(String dir) {
        PersistenceConfig.dir = validate(dir, "Directory");
    }

    public static String getDbfilename() {
        return dbfilename;
    }

    public static void setDbfilename(String dbfilename) {
        PersistenceConfig.dbfilename = validate(dbfilename, "DB filename");
    }

    public static String getAppendonly() {
        return appendonly;
    }

    public static void setAppendonly(String appendonly) {
        validate(appendonly, "Appendonly");

        if (!appendonly.equalsIgnoreCase("yes") &&
                !appendonly.equalsIgnoreCase("no"))
            throw new IllegalArgumentException("Invalid appendonly value");

        PersistenceConfig.appendonly = appendonly;
    }

    public static String getAppenddirname() {
        return appenddirname;
    }

    public static void setAppenddirname(String appenddirname) {
        PersistenceConfig.appenddirname = validate(appenddirname, "Append directory");
    }

    public static String getAppendfilename() {
        return appendfilename;
    }

    public static void setAppendfilename(String appendfilename) {
        PersistenceConfig.appendfilename = validate(appendfilename, "Append filename");
    }

    public static String getAppendfsync() {
        return appendfsync;
    }

    public static void setAppendfsync(String appendfsync) {
        validate(appendfsync, "Append fsync");

        if (!appendfsync.equalsIgnoreCase("always") &&
                !appendfsync.equalsIgnoreCase("everysec") &&
                !appendfsync.equalsIgnoreCase("no"))
            throw new IllegalArgumentException("Invalid appendfsync value");

        PersistenceConfig.appendfsync = appendfsync;
    }
}