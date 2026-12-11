package config;

public class PersistenceConfig {

    private static volatile String dir = "/app";
    private static volatile String dbfilename = "dump.rdb";

    private static volatile String appendonly = "no";
    private static volatile String appenddirname = "appendonlydir";
    private static volatile String appendfilename = "appendonly.aof";
    private static volatile String appendfsync = "everysec";

    private static volatile boolean replaying = false;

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
        PersistenceConfig.dir = dir;
    }

    public static String getDbfilename() {
        return dbfilename;
    }

    public static void setDbfilename(String dbfilename) {
        PersistenceConfig.dbfilename = dbfilename;
    }

    public static String getAppendonly() {
        return appendonly;
    }

    public static void setAppendonly(String appendonly) {
        PersistenceConfig.appendonly = appendonly;
    }

    public static String getAppenddirname() {
        return appenddirname;
    }

    public static void setAppenddirname(String appenddirname) {
        PersistenceConfig.appenddirname = appenddirname;
    }

    public static String getAppendfilename() {
        return appendfilename;
    }

    public static void setAppendfilename(String appendfilename) {
        PersistenceConfig.appendfilename = appendfilename;
    }

    public static String getAppendfsync() {
        return appendfsync;
    }

    public static void setAppendfsync(String appendfsync) {
        PersistenceConfig.appendfsync = appendfsync;
    }
}