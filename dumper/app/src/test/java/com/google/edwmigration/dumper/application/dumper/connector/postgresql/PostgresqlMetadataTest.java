/*
 * Copyright 2022-2025 Google LLC
 * Copyright 2013-2021 CompilerWorks
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.edwmigration.dumper.application.dumper.connector.postgresql;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import com.google.edwmigration.dumper.application.dumper.ConnectorArguments;
import com.google.edwmigration.dumper.application.dumper.connector.AbstractConnectorExecutionTest;
import com.google.edwmigration.dumper.application.dumper.connector.MetadataConnector;
import com.google.edwmigration.dumper.application.dumper.connector.mysql.MysqlMetadataConnectorTest;
import com.google.edwmigration.dumper.application.dumper.task.Task;
import com.google.edwmigration.dumper.application.dumper.task.TaskCategory;
import com.google.edwmigration.dumper.application.dumper.task.TaskSetStateImpl;
import com.google.edwmigration.dumper.application.dumper.task.TaskState;
import com.google.edwmigration.dumper.test.TestUtils;
import java.io.File;
import java.util.ArrayList;
import java.util.List;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** */
@RunWith(JUnit4.class)
public class PostgresqlMetadataTest extends AbstractConnectorExecutionTest {

  @SuppressWarnings("UnusedVariable")
  private static final Logger logger = LoggerFactory.getLogger(MysqlMetadataConnectorTest.class);

  private static final String SUBPROJECT = "compilerworks-application-dumper";

  private static final File PG_DUMPER_TEST =
      new File(TestUtils.getTestResourcesDir(SUBPROJECT), "dumper-test/postgresql.sql");

  private final MetadataConnector connector = new PostgresqlMetadataConnector();

  @Test
  public void testConnector() throws Exception {
    testConnectorDefaults(connector);
  }

  @Test
  public void testMetadata() throws Exception {
    // Or should we run with postgrseql in jenkins too ?
    Assume.assumeTrue(isDumperTest());

    File outputFile = TestUtils.newOutputFile("compilerworks-postgresql-metadata.zip");
    logger.debug("Output file: {}", outputFile.getAbsolutePath());

    runDumper(
        "--connector",
        connector.getName(),
        "--user",
        "cw",
        "--password",
        "password",
        "--output",
        outputFile.getAbsolutePath(),
        "--sqlscript",
        PG_DUMPER_TEST.getAbsolutePath());

    // TODO: load back, and confirm metadata with the content of postgresql.sql
  }

  @Test
  public void addTasksTo_guardsPrePg11FunctionsAndAggregatesBehindPg11OptionalTasks()
      throws Exception {
    List<Task<?>> tasks = new ArrayList<>();
    connector.addTasksTo(tasks, new ConnectorArguments("--connector", "postgresql"));

    assertFallbackPair(tasks, "functions-11.csv", "functions.csv");
    assertFallbackPair(tasks, "aggregates-11.csv", "aggregates.csv");
  }

  private static void assertFallbackPair(List<Task<?>> tasks, String pg11Path, String legacyPath) {
    Task<?> pg11Task = findTask(tasks, pg11Path);
    Task<?> legacyTask = findTask(tasks, legacyPath);

    assertTrue(tasks.indexOf(pg11Task) < tasks.indexOf(legacyTask));
    assertEquals(TaskCategory.OPTIONAL, pg11Task.getCategory());
    assertEquals(0, pg11Task.getConditions().length);
    assertEquals(TaskCategory.REQUIRED, legacyTask.getCategory());
    assertEquals(1, legacyTask.getConditions().length);

    TaskSetStateImpl pg11SucceededState = new TaskSetStateImpl();
    pg11SucceededState.setTaskResult(pg11Task, TaskState.SUCCEEDED, null);
    assertFalse(legacyTask.getConditions()[0].evaluate(pg11SucceededState));
    pg11SucceededState.setTaskResult(legacyTask, TaskState.SKIPPED, null);
    assertEquals(0L, pg11SucceededState.getFailedRequiredTaskCount());

    TaskSetStateImpl legacySucceededState = new TaskSetStateImpl();
    legacySucceededState.setTaskResult(pg11Task, TaskState.FAILED, null);
    assertTrue(legacyTask.getConditions()[0].evaluate(legacySucceededState));
    legacySucceededState.setTaskResult(legacyTask, TaskState.SUCCEEDED, null);
    assertEquals(0L, legacySucceededState.getFailedRequiredTaskCount());

    TaskSetStateImpl bothFailedState = new TaskSetStateImpl();
    bothFailedState.setTaskResult(pg11Task, TaskState.FAILED, null);
    bothFailedState.setTaskResult(legacyTask, TaskState.FAILED, null);
    assertEquals(1L, bothFailedState.getFailedRequiredTaskCount());
  }

  private static Task<?> findTask(List<Task<?>> tasks, String targetPath) {
    return tasks.stream()
        .filter(task -> targetPath.equals(task.getTargetPath()))
        .findFirst()
        .orElseThrow(() -> new AssertionError("Missing task for " + targetPath));
  }
}
