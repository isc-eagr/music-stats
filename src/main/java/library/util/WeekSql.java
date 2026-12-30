package library.util;

/** Counting the weeks that had plays: whole Monday to Sunday weeks, the same ones the Weeks list and the weekly charts use. */
public final class WeekSql {

    private WeekSql() {}

    /** Running number of a date column's week, so the week that crosses New Year stays one week. Julian day n - 0.5 is a Monday for every n divisible by 7. */
    public static String number(String dateColumn) {
        return "CAST((julianday(" + dateColumn + ") + 0.5) / 7 AS INTEGER)";
    }
}
