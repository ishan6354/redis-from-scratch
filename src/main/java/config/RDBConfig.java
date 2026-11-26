package config;

public class RDBConfig {
    private static  String dir ;
    private static String dbfilename ;

    public static String getDir() {
        return dir;
    }

    public static void setDir(String dir) {
        RDBConfig.dir = dir;
    }

    public static String getDbfilename() {
        return dbfilename;
    }

    public static void setDbfilename(String dbfilename) {
        RDBConfig.dbfilename = dbfilename;
    }
}
