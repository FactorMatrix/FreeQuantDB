package org.freequantdb.infrastructure.filesystem;

import java.awt.Desktop;
import java.awt.GraphicsEnvironment;
import java.io.IOException;
import java.nio.file.Path;
import javax.swing.JFileChooser;
import javax.swing.SwingUtilities;

/** Local browser actions only. Never accept a client-supplied path for launching a desktop application. */
public final class DesktopFolders {
    private DesktopFolders() {}

    public record Selection(String path) {}
    public record Opened(boolean opened) {}

    public static boolean available() {
        return !GraphicsEnvironment.isHeadless();
    }

    public static boolean canOpen() {
        try {
            return available() && Desktop.isDesktopSupported() && Desktop.getDesktop().isSupported(Desktop.Action.OPEN);
        } catch (java.awt.AWTError | LinkageError | UnsupportedOperationException unavailable) {
            return false;
        }
    }

    public static Opened open(Path folder) {
        if (!canOpen()) throw new IllegalArgumentException("桌面不可用。");
        try {
            Desktop.getDesktop().open(folder.toFile());
            return new Opened(true);
        } catch (IOException | UnsupportedOperationException error) {
            throw new IllegalArgumentException("无法打开行情文件夹。", error);
        }
    }

    public static Selection choose(Path folder) {
        if (!available()) throw new IllegalArgumentException("桌面不可用。");
        var result = new java.util.concurrent.atomic.AtomicReference<String>();
        try {
            SwingUtilities.invokeAndWait(() -> {
                var chooser = new JFileChooser(folder.toFile());
                chooser.setFileSelectionMode(JFileChooser.DIRECTORIES_ONLY);
                if (chooser.showOpenDialog(null) == JFileChooser.APPROVE_OPTION)
                    result.set(chooser.getSelectedFile().getAbsolutePath());
            });
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("选择目录已中断。", interrupted);
        } catch (java.lang.reflect.InvocationTargetException | java.awt.AWTError | LinkageError error) {
            throw new IllegalArgumentException("桌面不可用。", error);
        }
        return new Selection(result.get());
    }
}
