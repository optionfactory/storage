package net.optionfactory.storage;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

class FilesystemStorageTest {

    @Test
    public void rejectsPathsEscapingTheBase(@TempDir Path root) throws IOException {
        final var base = Files.createDirectories(root.resolve("base"));
        Files.writeString(root.resolve("secret.txt"), "secret");
        final var storage = new FilesystemStorage(base);

        Assertions.assertThrows(IllegalArgumentException.class, () -> storage.retrieve(Path.of("../secret.txt")));
    }

    @Test
    public void absoluteUrlJoinsSegmentsWithSlash(@TempDir Path base) {
        final var storage = new FilesystemStorage(base);

        Assertions.assertTrue(storage.absoluteUrl("a", "b.txt").endsWith("/a/b.txt"));
    }

    @Test
    public void deleteRemovesADirectoryRecursively(@TempDir Path base) throws IOException {
        Files.createDirectories(base.resolve("dir/sub"));
        Files.writeString(base.resolve("dir/a.txt"), "a");
        Files.writeString(base.resolve("dir/sub/b.txt"), "b");
        final var storage = new FilesystemStorage(base);

        storage.delete(Path.of("dir"));

        Assertions.assertFalse(Files.exists(base.resolve("dir")));
    }

    @Test
    public void deleteOfAMissingPathDoesNothing(@TempDir Path base) {
        final var storage = new FilesystemStorage(base);

        Assertions.assertDoesNotThrow(() -> storage.delete(Path.of("missing")));
    }

    @Test
    public void retrieveOfAMissingFileThrowsDataNotFound(@TempDir Path base) {
        final var storage = new FilesystemStorage(base);

        Assertions.assertThrows(DataNotFoundException.class, () -> storage.retrieve(Path.of("missing.txt")));
    }
}
