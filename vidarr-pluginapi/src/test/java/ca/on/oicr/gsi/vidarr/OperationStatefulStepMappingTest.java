package ca.on.oicr.gsi.vidarr;

import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.junit.Assert;
import org.junit.Test;
import tools.jackson.databind.JsonNode;

public class OperationStatefulStepMappingTest {
  public record TestState() {}

  private static final class RecordingOperation implements ActiveOperation<Void> {
    final List<String> errorLogs = new ArrayList<>();

    @Override
    public void debugInfo(JsonNode info, Void transaction) {}

    @Override
    public void error(String reason, Void transaction) {}

    @Override
    public boolean isLive() {
      return true;
    }

    @Override
    public void log(Level level, String message) {
      if (level == Level.ERROR) {
        errorLogs.add(message);
      }
    }

    @Override
    public JsonNode recoveryState() {
      return null;
    }

    @Override
    public void recoveryState(JsonNode state, Void transaction) {}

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

  @Test
  public void mappingExceptionLogsStackTrace() {
    final var operation = new RecordingOperation();
    final var errors = new ArrayList<String>();
    OperationAction.value(TestState.class, "input")
        .map(
            (TestState state, String input) -> {
              throw new IllegalStateException("boom");
            })
        .launch(new TestState())
        .launch(
            operation,
            new ActiveOperation.TransactionManager<Void>() {
              @Override
              public void inTransaction(Consumer<Void> transaction) {
                transaction.accept(null);
              }

              @Override
              public void scheduleTask(Runnable task) {
                task.run();
              }

              @Override
              public void scheduleTask(long delay, TimeUnit units, Runnable task) {
                task.run();
              }
            },
            new OperationControlFlow<TestState, Object>() {
              @Override
              public void cancel() {}

              @Override
              public void error(String error) {
                errors.add(error);
              }

              @Override
              public void next(Object o) {
                Assert.fail("Mapping should have failed");
              }

              @Override
              public JsonNode serializeNestedState(TestState state) {
                return OperationAction.MAPPER.valueToTree(state);
              }
            });

    Assert.assertEquals(List.of("boom"), errors);
    Assert.assertEquals(1, operation.errorLogs.size());
    final var logged = operation.errorLogs.get(0);
    Assert.assertTrue(logged, logged.contains("java.lang.IllegalStateException: boom"));
    Assert.assertTrue(logged, logged.contains("at ca.on.oicr.gsi.vidarr.OperationStatefulStepMappingTest"));
  }
}
