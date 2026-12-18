package ca.on.oicr.gsi.vidarr.cromwell;

import static ca.on.oicr.gsi.vidarr.cromwell.CromwellWorkflowEngine.MAPPER;

import ca.on.oicr.gsi.vidarr.ActiveOperation;
import ca.on.oicr.gsi.vidarr.OperationAction.Launcher;
import ca.on.oicr.gsi.vidarr.OperationControlFlow;
import ca.on.oicr.gsi.vidarr.OperationStatus;
import ca.on.oicr.gsi.vidarr.OutputProvisioner;
import java.io.DataInputStream;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

public class CromwellOutputProvisionerTest {

  /** An operation that keeps every recovery state written to it */
  private static final class RecordingOperation implements ActiveOperation<Void> {
    private final List<JsonNode> recoveryStates = new CopyOnWriteArrayList<>();

    @Override
    public void debugInfo(JsonNode info, Void transaction) {}

    @Override
    public void error(String reason, Void transaction) {}

    @Override
    public boolean isLive() {
      return true;
    }

    @Override
    public void log(Level level, String message) {}

    @Override
    public JsonNode recoveryState() {
      return recoveryStates.isEmpty() ? null : recoveryStates.get(recoveryStates.size() - 1);
    }

    @Override
    public void recoveryState(JsonNode state, Void transaction) {
      recoveryStates.add(state);
    }

    @Override
    public OperationStatus status() {
      return OperationStatus.INITIALIZING;
    }

    @Override
    public void status(OperationStatus status, Void transaction) {}

    @Override
    public String type() {
      return "test";
    }

    @Override
    public void type(String type, Void transaction) {}
  }

  private static final String CROMWELL_ID = "00000000-0000-0000-0000-000000000001";
  private static final String FULL_OUTPUTS =
      "{\"id\":\""
          + CROMWELL_ID
          + "\",\"outputs\":{"
          + "\"provisionFileOut.fileOutputPath\":\"/out/file.bam\","
          + "\"provisionFileOut.fileChecksum\":\"abc123\","
          + "\"provisionFileOut.fileChecksumType\":\"md5sum\","
          + "\"provisionFileOut.fileSizeBytes\":\"1234\"}}";
  private static final String OUTPUTS_WITHOUT_CHECKSUM =
      "{\"id\":\""
          + CROMWELL_ID
          + "\",\"outputs\":{"
          + "\"provisionFileOut.fileOutputPath\":\"/out/file.bam\","
          + "\"provisionFileOut.fileChecksumType\":\"md5sum\","
          + "\"provisionFileOut.fileSizeBytes\":\"1234\"}}";

  private ServerSocket cromwell;
  private final AtomicInteger outputRequests = new AtomicInteger();
  private final AtomicInteger submissions = new AtomicInteger();
  /** How many requests for the outputs get an empty set before Cromwell has written them */
  private volatile int emptyOutputResponses;
  /** Whether the outputs, once written, never include the checksum */
  private volatile boolean checksumNeverWritten;

  /**
   * Stand in for Cromwell: accept the submission, report the workflow as succeeded, and answer the
   * outputs request with nothing until the outputs have been "written"
   */
  @Before
  public void startCromwell() throws IOException {
    cromwell = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
    final var thread =
        new Thread(
            () -> {
              while (!cromwell.isClosed()) {
                try (final var socket = cromwell.accept()) {
                  respond(socket);
                } catch (IOException e) {
                  // Closed by the test, or a client that went away; either way, carry on
                }
              }
            });
    thread.setDaemon(true);
    thread.start();
  }

  private void respond(Socket socket) throws IOException {
    final var input = new DataInputStream(socket.getInputStream());
    final var requestLine = readLine(input);
    var length = 0;
    for (var header = readLine(input); !header.isEmpty(); header = readLine(input)) {
      final var separator = header.indexOf(':');
      if (separator > 0
          && header.substring(0, separator).trim().equalsIgnoreCase("Content-Length")) {
        length = Integer.parseInt(header.substring(separator + 1).trim());
      }
    }
    input.readFully(new byte[length]);
    final String status;
    final String body;
    if (requestLine.startsWith("POST /api/workflows/v1 ")) {
      submissions.incrementAndGet();
      status = "201 Created";
      body = "{\"id\":\"" + CROMWELL_ID + "\",\"status\":\"Submitted\"}";
    } else if (requestLine.startsWith("GET /api/workflows/v1/" + CROMWELL_ID + "/metadata")) {
      status = "200 OK";
      body = "{\"id\":\"" + CROMWELL_ID + "\",\"status\":\"Succeeded\"}";
    } else if (requestLine.startsWith("GET /api/workflows/v1/" + CROMWELL_ID + "/outputs ")) {
      status = "200 OK";
      body =
          outputRequests.incrementAndGet() <= emptyOutputResponses
              ? "{\"id\":\"" + CROMWELL_ID + "\",\"outputs\":{}}"
              : checksumNeverWritten ? OUTPUTS_WITHOUT_CHECKSUM : FULL_OUTPUTS;
    } else {
      status = "404 Not Found";
      body = "{}";
    }
    final var bytes = body.getBytes(StandardCharsets.UTF_8);
    final var output = socket.getOutputStream();
    output.write(
        String.format(
                "HTTP/1.1 %s\r\nContent-Type: application/json\r\nContent-Length: %d\r\n"
                    + "Connection: close\r\n\r\n",
                status, bytes.length)
            .getBytes(StandardCharsets.US_ASCII));
    output.write(bytes);
    output.flush();
  }

  private static String readLine(DataInputStream input) throws IOException {
    final var line = new StringBuilder();
    for (var c = input.read(); c != -1 && c != '\n'; c = input.read()) {
      if (c != '\r') {
        line.append((char) c);
      }
    }
    return line.toString();
  }

  @After
  public void stopCromwell() throws IOException {
    cromwell.close();
  }

  private CromwellOutputProvisioner provisioner() {
    final var provisioner = new CromwellOutputProvisioner();
    provisioner.setCromwellUrl("http://127.0.0.1:" + cromwell.getLocalPort());
    provisioner.setChunks(new int[0]);
    provisioner.setFileField("provisionFileOut.inputFilePath");
    provisioner.setOutputPrefixField("provisionFileOut.outputDirectory");
    provisioner.setStoragePathField("provisionFileOut.fileOutputPath");
    provisioner.setChecksumField("provisionFileOut.fileChecksum");
    provisioner.setChecksumTypeField("provisionFileOut.fileChecksumType");
    provisioner.setFileSizeField("provisionFileOut.fileSizeBytes");
    provisioner.setWdlVersion("1.0");
    provisioner.setWorkflowSource("version 1.0\nworkflow provisionFileOut {}");
    provisioner.startup();
    return provisioner;
  }

  private ProvisionState provisionState(CromwellOutputProvisioner provisioner) {
    final ObjectNode metadata = MAPPER.createObjectNode();
    metadata.put("outputDirectory", "/out");
    return provisioner.prepareProvisionInput("vidarr-run-id", "/in/file.bam", metadata);
  }

  @Test
  public void outputsNotYetWrittenAreFetchedAgain() throws InterruptedException {
    emptyOutputResponses = 1;
    final var provisioner = provisioner();
    final var errors = new CopyOnWriteArrayList<String>();
    final var paths = new CopyOnWriteArrayList<String>();
    final var operation = new RecordingOperation();
    run(provisioner.build().launch(provisionState(provisioner)), operation, errors, paths);

    Assert.assertEquals("Provision out should not have failed", List.of(), errors);
    Assert.assertEquals(List.of("/out/file.bam"), paths);
    Assert.assertEquals("Outputs requests", 2, outputRequests.get());
  }

  /**
   * A run that was waiting on its outputs when Vidarr was upgraded must resume from the state the
   * previous version saved, without submitting the provision-out workflow again
   */
  @Test
  public void runSavedBeforeOutputsRetryResumes() throws InterruptedException {
    emptyOutputResponses = 1;
    final var cromwellUrl = "http://127.0.0.1:" + cromwell.getLocalPort();
    // Recovery state written on entering the outputs sub-step, captured from the code before
    // missing outputs were retried
    final var savedState =
        MAPPER.readTree(
            ("{\"child\":{\"child\":{\"attempts\":0,\"state\":{\"cromwellId\":\"%1$s\","
                    + "\"cromwellServer\":\"%2$s\"}},\"state\":{\"attempts\":0,\"state\":"
                    + "{\"cromwellId\":\"%1$s\",\"cromwellServer\":\"%2$s\"}}},"
                    + "\"state\":{\"attempts\":0,\"state\":{\"cromwellUrl\":\"%2$s\","
                    + "\"fileName\":\"/in/file.bam\",\"metadata\":{\"outputDirectory\":\"/out\"},"
                    + "\"vidarrId\":\"vidarr-run-id\"}}}")
                .formatted(CROMWELL_ID, cromwellUrl));
    final var errors = new CopyOnWriteArrayList<String>();
    final var paths = new CopyOnWriteArrayList<String>();
    run(provisioner().build().recover(savedState), new RecordingOperation(), errors, paths);

    Assert.assertEquals("Provision out should not have failed", List.of(), errors);
    Assert.assertEquals(List.of("/out/file.bam"), paths);
    Assert.assertEquals("Cromwell submissions", 0, submissions.get());
  }

  /** Run an operation to completion, running every scheduled task at once regardless of delay */
  private static <State extends Record> void run(
      Launcher<State, OutputProvisioner.Result> launcher,
      RecordingOperation operation,
      List<String> errors,
      List<String> paths)
      throws InterruptedException {
    final var tasks = new LinkedBlockingQueue<Runnable>();
    final var done = new AtomicInteger();
    final var flow =
        new OperationControlFlow<State, OutputProvisioner.Result>() {
          @Override
          public void cancel() {
            done.incrementAndGet();
          }

          @Override
          public void error(String error) {
            errors.add(error);
            done.incrementAndGet();
          }

          @Override
          public void next(OutputProvisioner.Result result) {
            result.visit(
                new OutputProvisioner.ResultVisitor() {
                  @Override
                  public void file(
                      String storagePath,
                      String checksum,
                      String checksumType,
                      long size,
                      String metatype) {
                    paths.add(storagePath);
                  }

                  @Override
                  public void url(String url, Map<String, String> labels) {}
                });
            done.incrementAndGet();
          }

          @Override
          public JsonNode serializeNestedState(State state) {
            return MAPPER.valueToTree(state);
          }
        };
    tasks.add(
        () ->
            launcher.launch(
                operation,
                new ActiveOperation.TransactionManager<Void>() {
                  @Override
                  public void inTransaction(Consumer<Void> transaction) {
                    transaction.accept(null);
                  }

                  @Override
                  public void scheduleTask(Runnable task) {
                    tasks.add(task);
                  }

                  @Override
                  public void scheduleTask(long delay, TimeUnit units, Runnable task) {
                    tasks.add(task);
                  }
                },
                flow));
    // HTTP responses arrive on the client's own threads, so wait for them to schedule more work.
    // Stop once the run has finished and nothing has been scheduled for a while.
    for (var idle = 0; idle < 3; ) {
      final var task = tasks.poll(1, TimeUnit.SECONDS);
      if (task == null) {
        if (done.get() > 0) {
          idle++;
        }
        if (done.get() == 0 && idle++ > 10) {
          break;
        }
      } else {
        idle = 0;
        task.run();
      }
    }
    // Recorded so a test can check what shape of state a run leaves in the database
  }

  @Test
  public void presentOutputFieldIsReturned() {
    final ObjectNode outputs = MAPPER.createObjectNode();
    outputs.put("provisionFileOut.fileSize", "1234");
    Assert.assertEquals(
        "1234", outputs.get("provisionFileOut.fileSize").asString());
  }

  /** Once every retry is used up, the error must say which output field Cromwell never recorded */
  @Test
  public void missingOutputFieldIsNamedInError() throws InterruptedException {
    checksumNeverWritten = true;
    final var provisioner = provisioner();
    final var errors = new CopyOnWriteArrayList<String>();
    final var paths = new CopyOnWriteArrayList<String>();
    run(
        provisioner.build().launch(provisionState(provisioner)),
        new RecordingOperation(),
        errors,
        paths);

    Assert.assertEquals("Provision out should not have produced a file", List.of(), paths);
    Assert.assertEquals("Errors", 1, errors.size());
    Assert.assertTrue(errors.get(0), errors.get(0).contains("provisionFileOut.fileChecksum"));
    Assert.assertFalse(errors.get(0), errors.get(0).contains("provisionFileOut.fileSizeBytes"));
    // The first request plus every retry
    Assert.assertEquals("Outputs requests", 6, outputRequests.get());
  }
}
