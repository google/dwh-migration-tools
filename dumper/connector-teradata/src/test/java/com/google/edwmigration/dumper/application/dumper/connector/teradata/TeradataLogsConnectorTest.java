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
package com.google.edwmigration.dumper.application.dumper.connector.teradata;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.edwmigration.dumper.application.dumper.connector.teradata.AbstractTeradataConnector.DEF_LOG_TABLE;
import static com.google.edwmigration.dumper.application.dumper.connector.teradata.AbstractTeradataConnector.DEF_SQL_TABLE;
import static com.google.edwmigration.dumper.application.dumper.connector.teradata.TeradataQueryAssertions.assertQueryEquals;
import static java.nio.file.FileSystems.newFileSystem;
import static java.time.ZoneOffset.UTC;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.edwmigration.dumper.application.dumper.ConnectorArguments;
import com.google.edwmigration.dumper.application.dumper.connector.AbstractConnectorExecutionTest;
import com.google.edwmigration.dumper.application.dumper.handle.Handle;
import com.google.edwmigration.dumper.application.dumper.handle.JdbcHandle;
import com.google.edwmigration.dumper.application.dumper.io.FileSystemOutputHandleFactory;
import com.google.edwmigration.dumper.application.dumper.io.OutputHandleFactory;
import com.google.edwmigration.dumper.application.dumper.task.*;
import com.google.edwmigration.dumper.application.dumper.test.DumperTestUtils;
import com.google.edwmigration.dumper.plugin.lib.dumper.spi.TeradataLogsDumpFormat;
import java.io.File;
import java.net.URI;
import java.nio.file.FileSystem;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Clock;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

/** @author shevek */
@RunWith(JUnit4.class)
public class TeradataLogsConnectorTest extends AbstractConnectorExecutionTest {

  final TaskRunContextOps mockOptions = mock(TaskRunContextOps.class);

  private final TeradataLogsConnector connector = new TeradataLogsConnector();

  @Test
  public void addTasksTo_earliestTimestamp_comparedAsTimestampLiteral() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();
    ConnectorArguments arguments =
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--" + ConnectorArguments.OPT_QUERY_LOG_EARLIEST_TIMESTAMP,
            "2024-03-21");

    connector.addTasksTo(tasks, arguments);

    TeradataLogsJdbcTask logsTask =
        tasks.stream()
            .filter(TeradataLogsJdbcTask.class::isInstance)
            .map(TeradataLogsJdbcTask.class::cast)
            .findFirst()
            .get();
    String sql = logsTask.getOrCreateSql(expression -> true, ImmutableList.of("L.QueryID"));
    assertTrue(sql, sql.contains("L.StartTime >= CAST('2024-03-21 00:00:00' AS TIMESTAMP)"));
  }

  @Test
  public void addTaskTo_TableValidationTasksBeforeSelectTasks() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();
    ConnectorArguments arguments =
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--assessment",
            "-D"
                + TeradataLogsConnector.TeradataLogsConnectorProperty.RES_USAGE_SCPU_TABLE.getName()
                + "=scpu-table");
    connector.addTasksTo(tasks, arguments);

    final int latesTableValidationTaskOrder =
        IntStream.range(0, tasks.size())
            .filter(i -> tasks.get(i) instanceof TeradataTablesValidatorTask)
            .max()
            .getAsInt();
    ImmutableList<Integer> jdbcTaskOrders =
        IntStream.range(0, tasks.size())
            .filter(i -> tasks.get(i) instanceof AbstractJdbcTask)
            .filter(
                i ->
                    !(tasks.get(i)
                        instanceof TeradataTablesValidatorTask)) // filter out validation tasks
            .boxed()
            .collect(toImmutableList());

    for (int jdbcTaskOrder : jdbcTaskOrders) {
      assertTrue(
          TeradataTablesValidatorTask.class.getSimpleName()
              + " must be executed before any other JDBC task",
          latesTableValidationTaskOrder < jdbcTaskOrder);
    }
  }

  @Test
  public void addTaskTo_additionalTablesOnlyIfUserDefineSCPU() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();
    ConnectorArguments arguments =
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--assessment",
            "-D"
                + TeradataLogsConnector.TeradataLogsConnectorProperty.RES_USAGE_SCPU_TABLE.getName()
                + "=scpu-table");
    connector.addTasksTo(tasks, arguments);

    String utilityLogsTable =
        arguments.getDefinitionOrDefault(
            TeradataLogsConnector.TeradataLogsConnectorProperty.UTILITY_LOGS_TABLE);

    assertEquals(
        2, tasks.stream().filter(task -> task instanceof TeradataTablesValidatorTask).count());
    assertEquals(
        1,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter(
                (t) -> ((TeradataTablesValidatorTask) t).getTableNames().contains(utilityLogsTable))
            .count());
    assertEquals(
        1,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter((t) -> ((TeradataTablesValidatorTask) t).getTableNames().contains("scpu-table"))
            .count());
  }

  @Test
  public void addTaskTo_additionalTablesOnlyIfUserDefineSPMA() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();
    ConnectorArguments arguments =
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--assessment",
            "-D"
                + TeradataLogsConnector.TeradataLogsConnectorProperty.RES_USAGE_SPMA_TABLE.getName()
                + "=spma-table");
    connector.addTasksTo(tasks, arguments);

    String utilityLogsTable =
        arguments.getDefinitionOrDefault(
            TeradataLogsConnector.TeradataLogsConnectorProperty.UTILITY_LOGS_TABLE);

    assertEquals(
        2, tasks.stream().filter(task -> task instanceof TeradataTablesValidatorTask).count());
    assertEquals(
        1,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter(
                (t) -> ((TeradataTablesValidatorTask) t).getTableNames().contains(utilityLogsTable))
            .count());
    assertEquals(
        1,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter((t) -> ((TeradataTablesValidatorTask) t).getTableNames().contains("spma-table"))
            .count());
  }

  @Test
  public void addTaskTo_additionalTablesCheckForAssessment() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(
        tasks, new ConnectorArguments("--connector", connector.getName(), "--assessment"));

    Stream<Task<?>> taskStream =
        tasks.stream().filter(task -> task instanceof TeradataTablesValidatorTask);
    assertEquals(2, taskStream.count());
  }

  @Test
  public void addTasksTo_containsValidationTaskForRequiredTables() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    ConnectorArguments arguments = new ConnectorArguments("--connector", connector.getName());
    connector.addTasksTo(tasks, arguments);

    String utilityLogsTable =
        arguments.getDefinitionOrDefault(
            TeradataLogsConnector.TeradataLogsConnectorProperty.UTILITY_LOGS_TABLE);
    QueryLogTableNames logTableNames = QueryLogTableNamesResolver.resolve(arguments);

    assertEquals(
        1, tasks.stream().filter(task -> task instanceof TeradataTablesValidatorTask).count());
    assertEquals(
        0,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter(
                (t) -> ((TeradataTablesValidatorTask) t).getTableNames().contains(utilityLogsTable))
            .count());
    assertEquals(
        1,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter(
                (t) ->
                    ((TeradataTablesValidatorTask) t)
                        .getTableNames()
                        .contains(logTableNames.queryLogsTableName()))
            .count());
    assertEquals(
        1,
        tasks.stream()
            .filter(task -> task instanceof TeradataTablesValidatorTask)
            .filter(
                (t) ->
                    ((TeradataTablesValidatorTask) t)
                        .getTableNames()
                        .contains(logTableNames.sqlLogsTableName()))
            .count());
  }

  @Test
  public void addTasksTo_commonConnectorTest_success() throws Exception {
    testConnectorDefaults(connector);
  }

  @Test
  public void addTasksTo_executeQuery_success() throws Exception {
    File dbFile = DumperTestUtils.newJdbcFile(getClass().getSimpleName());
    File zipFile = DumperTestUtils.newZipFile(getClass().getSimpleName());

    dbFile.delete();
    zipFile.delete();

    URI outputUri = URI.create("jar:" + zipFile.toURI());
    ImmutableList<String> scripts =
        ImmutableList.of(
            "attach ':memory:' as dbc",
            String.format(
                "create table %s (UserName varchar, errorcode int, StartTime int)", DEF_LOG_TABLE),
            String.format("create table %s (QueryID int)", DEF_SQL_TABLE));
    // This isn't great because all the column-validity queries fail.
    try (JdbcHandle handle = DumperTestUtils.newJdbcHandle(dbFile);
        FileSystem fileSystem = newFileSystem(outputUri, ImmutableMap.of("create", "true"))) {
      try (Connection connection = handle.getDataSource().getConnection();
          Statement statement = connection.createStatement()) {
        for (String script : scripts) {
          statement.execute(script);
        }
      }
      ConnectorArguments arguments =
          ConnectorArguments.create(
              ImmutableList.of("--connector", "teradata-logs", "--query-log-days", "1"));
      TaskRunContext runContext = testContext(fileSystem, handle, mockOptions, arguments);
      List<Task<?>> tasks = new ArrayList<>();
      connector.addTasksTo(tasks, arguments);
      for (Task<?> task : tasks) {
        task.run(runContext);
      }
    }
  }

  @Test
  public void addTasksTo_containsDumpMetadataTask() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(tasks, new ConnectorArguments("--connector", connector.getName()));

    // Assert
    assertEquals(1, tasks.stream().filter(task -> task instanceof DumpMetadataTask).count());
  }

  @Test
  public void addTasksTo_containsFormatTask() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(tasks, new ConnectorArguments("--connector", connector.getName()));

    // Assert
    assertEquals(1, tasks.stream().filter(task -> task instanceof FormatTask).count());
  }

  @Test
  public void addTasksTo_noAssessmentFlag_assessmentNotAddedToRelevantTasks() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(tasks, new ConnectorArguments("--connector", connector.getName()));

    // Assert
    assertTrue(tasks.stream().noneMatch(task -> task instanceof TeradataAssessmentLogsJdbcTask));
  }

  @Test
  public void addTasksTo_withAssessmentFlag_assessmentAddedToAllRelevantTasks() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(
        tasks, new ConnectorArguments("--connector", connector.getName(), "--assessment"));

    // Assert
    assertTrue(
        tasks.stream()
            .filter(task -> task instanceof TeradataLogsJdbcTask)
            .allMatch(task -> task instanceof TeradataAssessmentLogsJdbcTask));
  }

  @Test
  public void addTasksTo_teradataLogsJdbcTaskForOneHour() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(
        tasks,
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--query-log-start",
            "2023-12-22 00:00:00",
            "--query-log-end",
            "2023-12-22 01:00:00"));

    // Assert
    List<String> queries =
        tasks.stream()
            .filter(task -> task instanceof TeradataLogsJdbcTask)
            .map(
                task ->
                    ((TeradataLogsJdbcTask) task)
                        .getOrCreateSql(unused -> true, ImmutableList.of("SampleColumn")))
            .collect(toImmutableList());
    assertEquals(1, queries.size());
    assertQueryEquals(
        "SELECT SampleColumn FROM dbc.DBQLogTbl L WHERE"
            + " L.StartTime >= CAST('2023-12-22T00:00:00Z' AS TIMESTAMP) AND"
            + " L.StartTime < CAST('2023-12-22T01:00:00Z' AS TIMESTAMP) AND L.ErrorCode=0 AND L.UserName <> 'DBC'",
        getOnlyElement(queries));
  }

  @Test
  public void addTasksTo_teradataLogsJdbcTasksForTwoHours() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(
        tasks,
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--query-log-start",
            "2023-12-22 00:00:00",
            "--query-log-end",
            "2023-12-22 02:00:00"));

    // Assert
    List<String> queries =
        tasks.stream()
            .filter(task -> task instanceof TeradataLogsJdbcTask)
            .map(
                task ->
                    ((TeradataLogsJdbcTask) task)
                        .getOrCreateSql(unused -> true, ImmutableList.of("SampleColumn")))
            .collect(toImmutableList());
    assertEquals(
        "SELECT SampleColumn FROM dbc.DBQLogTbl L WHERE"
            + " L.StartTime >= CAST('2023-12-22T00:00:00Z' AS TIMESTAMP) AND"
            + " L.StartTime < CAST('2023-12-22T01:00:00Z' AS TIMESTAMP) AND"
            + " L.ErrorCode=0 AND"
            + " L.UserName <> 'DBC'",
        queries.get(0));
    assertEquals(
        "SELECT SampleColumn FROM dbc.DBQLogTbl L WHERE"
            + " L.StartTime >= CAST('2023-12-22T01:00:00Z' AS TIMESTAMP) AND"
            + " L.StartTime < CAST('2023-12-22T02:00:00Z' AS TIMESTAMP)"
            + " AND L.ErrorCode=0"
            + " AND L.UserName <> 'DBC'",
        queries.get(1));
  }

  @Test
  public void addTasksTo_teradataAssessmentLogsJdbcTaskWithAssessmentFlag() throws Exception {
    List<Task<?>> tasks = new ArrayList<>();

    // Act
    connector.addTasksTo(
        tasks,
        new ConnectorArguments(
            "--connector",
            connector.getName(),
            "--query-log-start",
            "2023-12-22 00:00:00",
            "--query-log-end",
            "2023-12-22 01:00:00",
            "--assessment"));

    // Assert
    List<String> queries =
        tasks.stream()
            .filter(task -> task instanceof TeradataAssessmentLogsJdbcTask)
            .map(
                task ->
                    ((TeradataAssessmentLogsJdbcTask) task)
                        .getOrCreateSql(unused -> true, ImmutableList.of("ST.QueryID")))
            .collect(toImmutableList());
    assertEquals(1, queries.size());
    assertQueryEquals(
        "SELECT ST.QueryID"
            + " FROM dbc.QryLogV L LEFT OUTER JOIN dbc.DBQLSQLTbl ST ON (L.QueryID=ST.QueryID)"
            + " WHERE"
            + " L.StartTime >= CAST('2023-12-22T00:00:00Z' AS TIMESTAMP)"
            + " AND L.StartTime < CAST('2023-12-22T01:00:00Z' AS TIMESTAMP)"
            + " AND L.ErrorCode=0 ORDER BY ST.QueryID, ST.SQLRowNo",
        getOnlyElement(queries));
  }

  // exprs are usuall names, .. if not this test is junk
  private void checkNames(Enum<?>[] vals, String[] exprs) {
    assertEquals(vals.length, exprs.length);
    for (int j = 0; j < vals.length; j++) Assert.assertTrue(exprs[j].endsWith(vals[j].name()));
  }

  private void checkNames(Enum<?>[] vals, ImmutableList<String> expressions) {
    checkNames(vals, expressions.toArray(new String[0]));
  }

  @Test
  public void getDefaultFileName_forAssessment_success() {
    Instant instant = Instant.ofEpochMilli(1715346130945L);
    Clock clock = Clock.fixed(instant, UTC);

    String fileName = connector.getDefaultFileName(/* isAssessment= */ true, clock);

    assertEquals("dwh-migration-teradata-logs-20240510T130210.zip", fileName);
  }

  @Test
  public void getDefaultFileName_notForAssessment_success() {
    Instant instant = Instant.ofEpochMilli(1715346130945L);
    Clock clock = Clock.fixed(instant, UTC);

    String fileName = connector.getDefaultFileName(/* isAssessment= */ false, clock);

    assertEquals("dwh-migration-teradata-logs.zip", fileName);
  }

  @Test
  public void values_success() {
    checkNames(TeradataLogsDumpFormat.Header.values(), TeradataLogsJdbcTask.EXPRESSIONS);
    checkNames(
        TeradataLogsDumpFormat.HeaderLSql.values(),
        Teradata14LogsConnector.EXPRESSIONS_LSQL_TBL.toArray(
            new String[Teradata14LogsConnector.EXPRESSIONS_LSQL_TBL.size()]));
    checkNames(
        TeradataLogsDumpFormat.HeaderLog.values(),
        Teradata14LogsConnector.EXPRESSIONS_LOG_TBL.toArray(
            new String[Teradata14LogsConnector.EXPRESSIONS_LOG_TBL.size()]));
  }

  static TaskRunContext testContext(
      FileSystem fileSystem,
      Handle handle,
      TaskRunContextOps options,
      ConnectorArguments arguments) {
    OutputHandleFactory sinkFactory = new FileSystemOutputHandleFactory(fileSystem, "/");
    return new TaskRunContext(sinkFactory, handle, 10, options, arguments);
  }
}
