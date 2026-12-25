package com.phantan.common;

/**
 * Tiện ích mã màu ANSI cho Terminal Console.
 * Giúp hiển thị trực quan các trạng thái phân tán:
 * - Xanh lá: Thành công, Đồng bộ (SYNCHRONIZED), Đạt version mới
 * - Vàng: Đang bắt kịp (CATCHING_UP), Cảnh báo (WARN), Retry
 * - Đỏ: Sập node (CRASH), Lỗi mạng (ERROR), Vi phạm nhất quán
 * - Xanh dương/Cyan: Giao tiếp mạng (HTTP, REPLICATE, CATCH-UP REQUEST)
 */
public final class ConsoleColor {
    public static final String RESET = "\u001B[0m";
    public static final String BOLD = "\u001B[1m";

    public static final String RED = "\u001B[31m";
    public static final String GREEN = "\u001B[32m";
    public static final String YELLOW = "\u001B[33m";
    public static final String BLUE = "\u001B[34m";
    public static final String PURPLE = "\u001B[35m";
    public static final String CYAN = "\u001B[36m";
    public static final String WHITE = "\u001B[37m";

    // Phối màu sẵn sàng dùng
    public static String green(String text) { return GREEN + text + RESET; }
    public static String yellow(String text) { return YELLOW + text + RESET; }
    public static String red(String text) { return RED + text + RESET; }
    public static String cyan(String text) { return CYAN + text + RESET; }
    public static String bold(String text) { return BOLD + text + RESET; }

    private ConsoleColor() {}
}

