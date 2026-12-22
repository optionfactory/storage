package net.optionfactory.storage;


import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.List;
import java.util.UUID;


/**
 * Implementation of {@link Storage} that uses the local filesystem.
 */
public class FilesystemStorage implements Storage {

    private final Path base;

    /**
     * Constructs a FilesystemStorage with the specified base path.
     *
     * @param basePath the base directory for storage
     */
    public FilesystemStorage(Path basePath) {
        this.base = basePath;
    }

    @Override
    public void store(String name, Path file, Permissions ignored) {
        try {
            Files.createDirectories(base);
            Files.copy(file, resolve(Path.of(name)), StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    @Override
    public void store(Path target, Path sourceFile, Permissions ignored) {
        try {
            final var finalDestination = resolve(target);
            Files.createDirectories(finalDestination.getParent());
            Files.copy(sourceFile, finalDestination, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    @Override
    public void store(Path target, InputStream in, Permissions ignored) {
        try {
            final var finalDestination = resolve(target);
            Files.createDirectories(finalDestination.getParent());
            Files.copy(in, finalDestination, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    /**
     * Avoid to use! Save the RAM save the world!
     */
    @Override
    @Deprecated
    public void store(String name, byte[] data, String mimeType, Permissions ignored) {
        try {
            Files.createDirectories(base);
            Files.write(resolve(Path.of(name)), data);
        } catch (IOException ex) {
            throw new IllegalStateException(ex);
        }
    }

    @Override
    public InputStream retrieve(Path name) {
        try {
            return Files.newInputStream(resolve(name));
        } catch (IOException e) {
            throw new DataNotFoundException("Could not find %s".formatted(name), e);
        }
    }

    @Override
    public Path cacheLocally(InputStream inputStream) {
        try {
            final Path temp = Files.createTempFile(UUID.randomUUID().toString(), ".tmp");
            try (final OutputStream os = Files.newOutputStream(temp)) {
                inputStream.transferTo(os);
                return temp;
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public List<Path> list() {
        return retrieveListing(base);
    }

    @Override
    public List<Path> list(Path path) {
        return retrieveListing(resolve(path));
    }

    private List<Path> retrieveListing(Path path) {
        try (var list = Files.list(path)) {
            return list.toList();
        } catch (IOException ex) {
            throw new IllegalStateException("Unable to list storage repository", ex);
        }
    }

    @Override
    public void copy(Path sourceName, Path targetName) {
        try {
            final var finalDestination = resolve(targetName);
            Files.createDirectories(finalDestination.getParent());
            Files.copy(resolve(sourceName), finalDestination, StandardCopyOption.REPLACE_EXISTING);
        } catch (IOException ex) {
            throw new IllegalStateException("Unable to copy file", ex);
        }
    }

    @Override
    public String absoluteUrl(String... relativePath) {
        if (relativePath.length == 0) {
            throw new IllegalArgumentException("At least one relative path must be specified.");
        }
        //TODO: override uri generation with a pre-defined schema/domain if files are served somehow
        final String path = String.join(File.separator, relativePath);
        return resolve(Path.of(path)).toUri().toString();
    }

    @Override
    public void delete(Path target) {
        final var toBeDeleted = resolve(target);
        if (!Files.exists(toBeDeleted)) {
            return;
        }

        if (Files.isRegularFile(toBeDeleted)) {
            try {
                Files.delete(toBeDeleted);
                return;
            } catch (IOException ex) {
                throw new IllegalStateException("Unable to delete '%s'".formatted(target), ex);
            }
        }

        try {
            Files.walkFileTree(toBeDeleted, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.delete(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
                    Files.delete(dir);
                    return FileVisitResult.CONTINUE;
                }
            });
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

    }

    @Override
    public void publish(String name) {
        // noop
    }

    @Override
    public void unpublish(String name) {
        // noop
    }

    private Path resolve(Path other) {
        final var root = base.toAbsolutePath().normalize();
        if (!root.resolve(other).normalize().startsWith(root)) {
            throw new IllegalArgumentException("Path '%s' escapes the storage base".formatted(other));
        }
        return base.resolve(other);
    }

}
