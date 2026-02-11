package br.com.rapha.mapreduce.util;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

public final class FileUtils {
    private FileUtils() {}

    public static List<File> listFilesRecursively(File root) {
        if (root == null || !root.exists()) throw new IllegalArgumentException("Input path does not exist: " + root);
        List<File> files = new ArrayList<>();
        walk(root, files);
        return files;
    }

    private static void walk(File f, List<File> out) {
        if (f.isFile()) {
            out.add(f);
            return;
        }
        File[] children = f.listFiles();
        if (children == null) return;
        for (File c : children) walk(c, out);
    }

    public static void ensureEmptyDir(File dir) {
        if (dir.exists()) {
            deleteRecursively(dir);
        }
        if (!dir.mkdirs()) {
            throw new IllegalStateException("Failed to create output dir: " + dir);
        }
    }

    private static void deleteRecursively(File f) {
        File[] children = f.listFiles();
        if (children != null) {
            for (File c : children) deleteRecursively(c);
        }
        if (!f.delete()) {
            // ignore
        }
    }
}
