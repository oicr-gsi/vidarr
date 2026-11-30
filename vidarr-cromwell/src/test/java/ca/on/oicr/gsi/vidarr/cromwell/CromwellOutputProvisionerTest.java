package ca.on.oicr.gsi.vidarr.cromwell;

import static ca.on.oicr.gsi.vidarr.cromwell.CromwellWorkflowEngine.MAPPER;

import org.junit.Assert;
import org.junit.Test;
import tools.jackson.databind.node.ObjectNode;

public class CromwellOutputProvisionerTest {
  @Test
  public void presentOutputFieldIsReturned() {
    final ObjectNode outputs = MAPPER.createObjectNode();
    outputs.put("provisionFileOut.fileSize", "1234");
    Assert.assertEquals(
        "1234", CromwellOutputProvisioner.outputField(outputs, "provisionFileOut.fileSize"));
  }

  @Test
  public void missingOutputFieldIsNamedInError() {
    final ObjectNode outputs = MAPPER.createObjectNode();
    outputs.put("provisionFileOut.fileSize", "1234");
    try {
      CromwellOutputProvisioner.outputField(outputs, "provisionFileOut.checksum");
      Assert.fail("Expected an exception for a missing output field");
    } catch (Exception e) {
      Assert.assertTrue(e.getMessage(), e.getMessage().contains("provisionFileOut.checksum"));
    }
  }
}
