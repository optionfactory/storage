package net.optionfactory.storage.aws;

import net.optionfactory.storage.DataNotFoundException;
import net.optionfactory.storage.Permissions;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;

@Testcontainers
class S3StorageTest {

    @Container
    private static final GenericContainer<?> S3MOCK = new GenericContainer<>("adobe/s3mock:5.2.3").withExposedPorts(9090);

    private S3Client s3;
    private String bucket;
    private S3Storage storage;

    @BeforeEach
    public void setUp() {
        s3 = S3Client.builder()
                .endpointOverride(URI.create("http://%s:%d".formatted(S3MOCK.getHost(), S3MOCK.getMappedPort(9090))))
                .forcePathStyle(true)
                .region(Region.EU_WEST_1)
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("access", "secret")))
                .build();
        bucket = "bucket-" + UUID.randomUUID();
        s3.createBucket(b -> b.bucket(bucket));
        storage = new S3Storage(s3, bucket, 60);
    }

    @Test
    public void storingAFileSetsTheContentTypeFromItsExtension(@TempDir Path dir) throws IOException {
        final var file = Files.writeString(dir.resolve("report.pdf"), "%PDF-1.4");

        storage.store("report.pdf", file, Permissions.PRIVATE);

        Assertions.assertEquals("application/pdf", s3.headObject(h -> h.bucket(bucket).key("report.pdf")).contentType());
    }

    @Test
    public void retrieveReturnsTheStoredContent(@TempDir Path dir) throws IOException {
        storage.store("a/b.txt", Files.writeString(dir.resolve("b.txt"), "content"), Permissions.PRIVATE);

        try (var in = storage.retrieve(Path.of("a/b.txt"))) {
            Assertions.assertEquals("content", new String(in.readAllBytes()));
        }
    }

    @Test
    public void retrieveOfAMissingKeyThrowsDataNotFound() {
        Assertions.assertThrows(DataNotFoundException.class, () -> storage.retrieve(Path.of("missing.txt")));
    }

    @Test
    public void deleteRemovesTheTargetAndItsChildrenOnly(@TempDir Path dir) throws IOException {
        final var file = Files.writeString(dir.resolve("f.txt"), "f");
        storage.store("a", file, Permissions.PRIVATE);
        storage.store("a/x.txt", file, Permissions.PRIVATE);
        storage.store("ab/y.txt", file, Permissions.PRIVATE);

        storage.delete(Path.of("a"));

        Assertions.assertEquals(List.of(Path.of("ab/y.txt")), storage.list());
    }

    @Test
    public void deleteOfAMissingPathDoesNothing() {
        Assertions.assertDoesNotThrow(() -> storage.delete(Path.of("missing")));
    }

    @Test
    public void storingAStreamSetsTheContentTypeFromTheTargetExtension() {
        storage.store(Path.of("docs/report.pdf"), new ByteArrayInputStream("%PDF-1.4".getBytes(StandardCharsets.UTF_8)), Permissions.PRIVATE);

        Assertions.assertEquals("application/pdf", s3.headObject(h -> h.bucket(bucket).key("docs/report.pdf")).contentType());
    }
}
