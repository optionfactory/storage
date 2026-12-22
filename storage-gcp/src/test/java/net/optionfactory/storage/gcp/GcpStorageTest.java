package net.optionfactory.storage.gcp;

import com.google.cloud.NoCredentials;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.StorageOptions;
import net.optionfactory.storage.DataNotFoundException;
import net.optionfactory.storage.Permissions;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

@Testcontainers
class GcpStorageTest {

    @Container
    private static final GenericContainer<?> GCS = new GenericContainer<>("fsouza/fake-gcs-server:1.56.1").withExposedPorts(4443).withCommand("-scheme", "http");

    private static String endpoint;
    private GcpStorage storage;

    @BeforeAll
    public static void configureExternalUrl() throws IOException, InterruptedException {
        endpoint = "http://%s:%d".formatted(GCS.getHost(), GCS.getMappedPort(4443));
        final var request = HttpRequest.newBuilder(URI.create(endpoint + "/_internal/config"))
                .header("Content-Type", "application/json")
                .PUT(HttpRequest.BodyPublishers.ofString("{\"externalUrl\":\"%s\"}".formatted(endpoint)))
                .build();
        try (var http = HttpClient.newHttpClient()) {
            Assertions.assertEquals(200, http.send(request, HttpResponse.BodyHandlers.discarding()).statusCode());
        }
    }

    @BeforeEach
    public void setUp() {
        final var gcs = StorageOptions.newBuilder().setHost(endpoint).setProjectId("test").setCredentials(NoCredentials.getInstance()).build().getService();
        final var bucket = "bucket-" + UUID.randomUUID();
        gcs.create(BucketInfo.of(bucket));
        storage = new GcpStorage(gcs, bucket, true);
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
}
