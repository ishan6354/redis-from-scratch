package config;

public class PersistenceConfig {

    // Common persistence configuration
    private static String dir = "/app";

    // RDB configuration
    private static String dbfilename = "dump.rdb";

    // AOF configuration
    private static String appendonly = "no";
    private static String appenddirname = "appendonlydir";
    private static String appendfilename = "appendonly.aof";
    private static String appendfsync = "everysec";

    private static boolean replaying = false;

    public static boolean isReplaying() {
        return replaying;
    }

    public static void setReplaying(boolean value) {
        replaying = value;
    }
    // DIR
    public static String getDir() {
        return dir;
    }

    public static void setDir(String dir) {
        PersistenceConfig.dir = dir;
    }


    // RDB
    public static String getDbfilename() {
        return dbfilename;
    }

    public static void setDbfilename(String dbfilename) {
        PersistenceConfig.dbfilename = dbfilename;
    }


    // AOF - Enabled/Disabled
    public static String getAppendonly() {
        return appendonly;
    }

    public static void setAppendonly(String appendonly) {
        PersistenceConfig.appendonly = appendonly;
    }


    // AOF - Directory
    public static String getAppenddirname() {
        return appenddirname;
    }

    public static void setAppenddirname(String appenddirname) {
        PersistenceConfig.appenddirname = appenddirname;
    }


    // AOF - Filename
    public static String getAppendfilename() {
        return appendfilename;
    }

    public static void setAppendfilename(String appendfilename) {
        PersistenceConfig.appendfilename = appendfilename;
    }


    // AOF - Fsync policy
    public static String getAppendfsync() {
        return appendfsync;
    }

    public static void setAppendfsync(String appendfsync) {
        PersistenceConfig.appendfsync = appendfsync;
    }
}