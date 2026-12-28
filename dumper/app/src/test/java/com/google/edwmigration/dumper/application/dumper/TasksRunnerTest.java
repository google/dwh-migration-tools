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
package com.google.edwmigration.dumper.application.dumper;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.*;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.google.common.collect.ImmutableList;
import com.google.common.io.ByteSink;
import com.google.edwmigration.dumper.application.dumper.handle.Handle;
import com.google.edwmigration.dumper.application.dumper.handle.JdbcHandle;
import com.google.edwmigration.dumper.application.dumper.io.FileSystemOutputHandleFactory;
import com.google.edwmigration.dumper.application.dumper.io.OutputHandleFactory;
import com.google.edwmigration.dumper.application.dumper.task.AbstractJdbcTask;
import com.google.edwmigration.dumper.application.dumper.task.AbstractTask;
import com.google.edwmigration.dumper.application.dumper.task.ParallelTaskGroup;
import com.google.edwmigration.dumper.application.dumper.task.Task;
import com.google.edwmigration.dumper.application.dumper.task.TaskRunContext;
import com.google.edwmigration.dumper.application.dumper.task.TaskSetStateCollector;
import com.google.edwmigration.dumper.application.dumper.task.TaskSetStateImpl;
import com.google.edwmigration.dumper.application.dumper.task.TaskState;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.contrib.java.lang.system.RestoreSystemProperties;
import org.junit.contrib.java.lang.system.SystemOutRule;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;
import org.slf4j.LoggerFactory;

@RunWith(JUnit4.class)
public class TasksRunnerTest {
  @Rule public final SystemOutRule systemOutRule = new SystemOutRule().enableLog();

  @Rule
  public final RestoreSystemProperties restoreSystemProperties = new RestoreSystemProperties();

  @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

  @Before
  public void setUp() {
    System.setProperty("org.slf4j.simpleLogger.logFile", "System.out");
    System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", "info");
  }

  @Test
  public void run_taskFails_exceptionFileOmitsCommandLineSecrets() throws Exception {
    String secret = "S3cr3t-Value-For-Test";
    System.setProperty("sun.java.command", "Main --connector test --password " + secret);
    Path outputRoot = temporaryFolder.getRoot().toPath();
    ConnectorArguments arguments = new ConnectorArguments("--connector", "test");
    TasksRunner runner =
        new TasksRunner(
            new FileSystemOutputHandleFactory(outputRoot),
            mock(Handle.class),
            new TaskSetStateImpl(),
            ImmutableList.of(new FailingTask()),
            arguments);

    runner.run();

    Path exceptionFile = outputRoot.resolve(FailingTask.TARGET_PATH + ".exception.txt");
    String report = new String(Files.readAllBytes(exceptionFile), UTF_8);
    assertTrue(report.contains(FailingTask.MESSAGE));
    assertFalse(report.contains(secret));
  }

  private static class FailingTask implements Task<Void> {

    static final String TARGET_PATH = "failing.csv";
    static final String MESSAGE = "Simulated task failure";

    @Override
    public String getTargetPath() {
      return TARGET_PATH;
    }

    @Override
    public Void run(TaskRunContext context) {
      throw new IllegalStateException(MESSAGE);
    }

    @Override
    public boolean handleException(Exception e) {
      // Keeps the expected failure out of the test log.
      return true;
    }
  }

  @Test
  public void run_ioExceptionWithNullMessage_marksFailedWritesExceptionAndContinues()
      throws Exception {
    Path outputRoot = temporaryFolder.getRoot().toPath();
    ConnectorArguments arguments = new ConnectorArguments("--connector", "test");
    TaskSetStateImpl state = new TaskSetStateImpl();
    AtomicBoolean secondRan = new AtomicBoolean();
    Task<Void> failingTask =
        new AbstractTask<Void>("eof-failing.csv") {
          @Override
          protected Void doRun(TaskRunContext context, ByteSink sink, Handle handle)
              throws Exception {
            throw new EOFException();
          }

          @Override
          public String describeSourceData() {
            return "test";
          }
        };
    Task<Void> succeedingTask =
        new AbstractTask<Void>("second.csv") {
          @Override
          protected Void doRun(TaskRunContext context, ByteSink sink, Handle handle)
              throws Exception {
            secondRan.set(true);
            sink.asCharSink(UTF_8).write("ok");
            return null;
          }

          @Override
          public String describeSourceData() {
            return "test";
          }
        };
    TasksRunner runner =
        new TasksRunner(
            new FileSystemOutputHandleFactory(outputRoot),
            mock(Handle.class),
            state,
            ImmutableList.of(failingTask, succeedingTask),
            arguments);

    runner.run();

    assertEquals(TaskState.FAILED, state.getTaskState(failingTask));
    Path exceptionFile = outputRoot.resolve("eof-failing.csv.exception.txt");
    assertTrue(Files.exists(exceptionFile));
    assertTrue(new String(Files.readAllBytes(exceptionFile), UTF_8).contains("EOFException"));
    assertTrue(secondRan.get());
    assertEquals(TaskState.SUCCEEDED, state.getTaskState(succeedingTask));
    assertEquals("ok", new String(Files.readAllBytes(outputRoot.resolve("second.csv")), UTF_8));
  }

  @Test
  public void run_parallelGroupIoExceptionWithNullMessage_marksChildFailedAndSiblingSucceeds()
      throws Exception {
    Path outputRoot = temporaryFolder.getRoot().toPath();
    ConnectorArguments arguments = new ConnectorArguments("--connector", "test");
    TaskSetStateImpl state = new TaskSetStateImpl();
    AtomicBoolean siblingRan = new AtomicBoolean();
    AbstractJdbcTask<Void> failingChild =
        new AbstractJdbcTask<Void>("parallel-eof.csv") {
          @Override
          protected Void doRun(TaskRunContext context, ByteSink sink, Handle handle)
              throws Exception {
            throw new EOFException();
          }

          @Override
          protected Void doInConnection(
              TaskRunContext context, JdbcHandle jdbcHandle, ByteSink sink, Connection connection) {
            return null;
          }

          @Override
          public String describeSourceData() {
            return "test";
          }
        };
    AbstractJdbcTask<Void> succeedingChild =
        new AbstractJdbcTask<Void>("parallel-ok.csv") {
          @Override
          protected Void doRun(TaskRunContext context, ByteSink sink, Handle handle)
              throws Exception {
            siblingRan.set(true);
            sink.asCharSink(UTF_8).write("ok");
            return null;
          }

          @Override
          protected Void doInConnection(
              TaskRunContext context, JdbcHandle jdbcHandle, ByteSink sink, Connection connection) {
            return null;
          }

          @Override
          public String describeSourceData() {
            return "test";
          }
        };
    ParallelTaskGroup group =
        new ParallelTaskGroup.Builder("test")
            .addTask(failingChild)
            .addTask(succeedingChild)
            .build();
    TasksRunner runner =
        new TasksRunner(
            new FileSystemOutputHandleFactory(outputRoot),
            mock(Handle.class),
            state,
            ImmutableList.of(group),
            arguments);

    runner.run();

    assertEquals(TaskState.SUCCEEDED, state.getTaskState(group));
    assertEquals(TaskState.FAILED, state.getTaskState(failingChild));
    Path exceptionFile = outputRoot.resolve("parallel-eof.csv.exception.txt");
    assertTrue(Files.exists(exceptionFile));
    assertTrue(new String(Files.readAllBytes(exceptionFile), UTF_8).contains("EOFException"));
    assertTrue(siblingRan.get());
    assertEquals(TaskState.SUCCEEDED, state.getTaskState(succeedingChild));
  }

  @Test
  public void run_ioExceptionWithAccessControlSuffix_preservesFailureHandling() throws Exception {
    Path outputRoot = temporaryFolder.getRoot().toPath();
    ConnectorArguments arguments = new ConnectorArguments("--connector", "test");
    TaskSetStateImpl state = new TaskSetStateImpl();
    AtomicBoolean handleExceptionCalled = new AtomicBoolean();
    AtomicBoolean secondRan = new AtomicBoolean();
    String message =
        "org.apache.hadoop.security.AccessControlException: SIMPLE authentication is not"
            + " enabled.  Available:[TOKEN, KERBEROS]";
    Task<Void> accessDeniedTask =
        new AbstractTask<Void>("access-denied.csv") {
          @Override
          protected Void doRun(TaskRunContext context, ByteSink sink, Handle handle)
              throws Exception {
            throw new IOException(message);
          }

          @Override
          public boolean handleException(Exception e) {
            handleExceptionCalled.set(true);
            return false;
          }

          @Override
          public String describeSourceData() {
            return "test";
          }
        };
    Task<Void> succeedingTask =
        new AbstractTask<Void>("after-access-denied.csv") {
          @Override
          protected Void doRun(TaskRunContext context, ByteSink sink, Handle handle)
              throws Exception {
            secondRan.set(true);
            sink.asCharSink(UTF_8).write("ok");
            return null;
          }

          @Override
          public String describeSourceData() {
            return "test";
          }
        };
    TasksRunner runner =
        new TasksRunner(
            new FileSystemOutputHandleFactory(outputRoot),
            mock(Handle.class),
            state,
            ImmutableList.of(accessDeniedTask, succeedingTask),
            arguments);

    Logger logger = (Logger) LoggerFactory.getLogger(TasksRunner.class);
    ListAppender<ILoggingEvent> appender = new ListAppender<>();
    appender.start();
    logger.addAppender(appender);
    try {
      runner.run();
    } finally {
      logger.detachAppender(appender);
      appender.stop();
    }

    assertTrue(handleExceptionCalled.get());
    assertTrue(
        appender.list.stream()
            .anyMatch(
                event ->
                    event.getLevel() == Level.WARN
                        && event
                            .getFormattedMessage()
                            .startsWith("Task failed due to access denied:")
                        && event.getThrowableProxy() == null));
    assertEquals(TaskState.FAILED, state.getTaskState(accessDeniedTask));
    Path exceptionFile = outputRoot.resolve("access-denied.csv.exception.txt");
    assertTrue(Files.exists(exceptionFile));
    assertTrue(new String(Files.readAllBytes(exceptionFile), UTF_8).contains(message));
    assertTrue(secondRan.get());
    assertEquals(TaskState.SUCCEEDED, state.getTaskState(succeedingTask));
  }

  @Test
  public void testCreateContext_returnsValidTaskRunContext() throws IOException {
    OutputHandleFactory mockSinkFactory = mock(OutputHandleFactory.class);
    Handle mockHandle = mock(Handle.class);
    int threadPoolSize = 2;
    TaskSetStateCollector mockState = mock(TaskSetStateImpl.class);
    ConnectorArguments arguments = new ConnectorArguments("--connector", "test");
    TasksRunner runner =
        new TasksRunner(mockSinkFactory, mockHandle, mockState, Collections.emptyList(), arguments);

    try {
      java.lang.reflect.Method method =
          TasksRunner.class.getDeclaredMethod(
              "createContext",
              OutputHandleFactory.class,
              Handle.class,
              int.class,
              ConnectorArguments.class);
      method.setAccessible(true);
      Object context =
          method.invoke(runner, mockSinkFactory, mockHandle, threadPoolSize, arguments);

      assertNotNull(context);
      assertTrue(context instanceof TaskRunContext);

      TaskRunContext taskRunContext = (TaskRunContext) context;
      assertEquals(mockHandle, taskRunContext.getHandle());
      assertEquals(arguments, taskRunContext.getArguments());
    } catch (Exception e) {
      fail("Reflection failed: " + e.getMessage());
    }
  }
}
