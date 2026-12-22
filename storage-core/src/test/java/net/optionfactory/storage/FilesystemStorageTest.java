package net.optionfactory.storage;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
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
    @SuppressWarnings("deprecation")
    public void storingBytesOverwritesTheWholeFile(@TempDir Path base) throws IOException {
        final var storage = new FilesystemStorage(base);
        storage.store("f.txt", "abcdef".getBytes(StandardCharsets.UTF_8), "text/plain", Permissions.PRIVATE);
        storage.store("f.txt", "xy".getBytes(StandardCharsets.UTF_8), "text/plain", Permissions.PRIVATE);

        Assertions.assertEquals("xy", Files.readString(base.resolve("f.txt")));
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

    @Test
    public void copyReplacesAnExistingTarget(@TempDir Path base) throws IOException {
        Files.writeString(base.resolve("source.txt"), "new");
        Files.writeString(base.resolve("target.txt"), "old");
        final var storage = new FilesystemStorage(base);

        storage.copy(Path.of("source.txt"), Path.of("target.txt"));

        Assertions.assertEquals("new", Files.readString(base.resolve("target.txt")));
    }

    @Test
    public void copyCreatesTheMissingDirectoriesOfTheTarget(@TempDir Path base) throws IOException {
        Files.writeString(base.resolve("source.txt"), "content");
        final var storage = new FilesystemStorage(base);

        storage.copy(Path.of("source.txt"), Path.of("new/dir/target.txt"));

        Assertions.assertEquals("content", Files.readString(base.resolve("new/dir/target.txt")));
    }
}
