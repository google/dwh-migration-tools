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
package com.google.edwmigration.dumper.application.dumper.connector.oracle;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import org.junit.Assume;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class OracleTcoDiscoveryScriptTest {

  private static final List<String> EXPECTED_CSVS =
      Arrays.asList(
          "used-space-details.csv",
          "osstat.csv",
          "cell-config.csv",
          "db-info.csv",
          "app-schemas-pdbs.csv",
          "sys-metric-history.csv",
          "segment-stats.csv");

  @Rule public final TemporaryFolder temp = new TemporaryFolder();

  private Path repoRoot;
  private Path sourceOracleDir;
  private Path oracleStatsCdbDir;

  @Before
  public void setUp() {
    Assume.assumeFalse(
        "Skipping bash script test on Windows",
        System.getProperty("os.name", "").toLowerCase(Locale.ROOT).startsWith("win"));
    repoRoot = findRepoRoot();
    sourceOracleDir = repoRoot.resolve("migration-discovery-scripts/oracle");
    oracleStatsCdbDir = repoRoot.resolve("dumper/app/src/main/resources/oracle-stats/cdb");
    assertTrue(
        "Expected SQL dir to exist at " + oracleStatsCdbDir, Files.isDirectory(oracleStatsCdbDir));
  }

  @Test
  public void ora01017AuthFailure_runsSingleSqlplusCallAndWritesNoZip() throws Exception {
    Path scriptDir = setupSourceCheckoutLayout();
    Path callLog = temp.newFile("auth-calls.log").toPath();
    Files.write(callLog, new byte[0]);
    Path fakeBin =
        writeFakeSqlplus(
            callLog,
            "if [ \"$1\" != '-s' ] || [ \"$2\" != '-L' ]; then\n"
                + "  echo \"Unexpected flags: $1 $2\" >&2\n"
                + "  exit 2\n"
                + "fi\n"
                + "echo 'ERROR:'\n"
                + "echo 'ORA-01017: invalid username/password; logon denied'\n"
                + "exit 1\n");

    RunResult result = runScript(scriptDir, fakeBin, "user/badpass@localhost:1521/ORCLCDB");

    assertNotEquals("Script must fail when sqlplus fails", 0, result.exitCode);
    assertEquals(
        "Wrong password must invoke sqlplus exactly once before exiting",
        1,
        Files.readAllLines(callLog, UTF_8).size());
    assertTrue("Expected [ERROR] in stderr:\n" + result.stderr, result.stderr.contains("[ERROR]"));
    assertTrue(
        "Expected ORA-01017 in stderr:\n" + result.stderr,
        result.stderr.contains("ORA-01017: invalid username/password; logon denied"));
    assertFalse(
        "Connection string/password must not appear in output:\n" + result.output,
        result.output.contains("badpass"));
    assertFalse(
        "Did not expect [SUCCESS] in output:\n" + result.output,
        result.output.contains("[SUCCESS]"));
    assertFalse(
        "ZIP must not be created when connection check fails",
        Files.exists(scriptDir.resolve("oracle_assessment_tco.zip")));
    assertFalse(
        "Metadata file must not be created when connection check fails",
        Files.exists(scriptDir.resolve("out/compilerworks-metadata.yaml")));
    assertFalse(Files.exists(scriptDir.resolve(".query.sql")));
  }

  @Test
  public void partialFailure_reportsSpooledErrorToStderrAndPackagesSuccessfulExtracts()
      throws Exception {
    Path scriptDir = setupSourceCheckoutLayout();
    Path callLog = temp.newFile("partial-calls.log").toPath();
    Files.write(callLog, new byte[0]);
    Path fakeBin =
        writeFakeSqlplus(
            callLog,
            "if [ \"$#\" -eq 4 ]; then\n"
                + "  exit 0\n"
                + "fi\n"
                + "query_file=\"$5\"\n"
                + "out_csv=\"$6\"\n"
                + "if grep -q 'cdb_hist_' \"$query_file\"; then\n"
                + "  if grep -q '?' \"$query_file\"; then\n"
                + "    echo 'Unreplaced ? placeholder in query' >&2\n"
                + "    exit 2\n"
                + "  fi\n"
                + "  echo 'ORA-00942: table or view does not exist' > \"$out_csv\"\n"
                + "  exit 1\n"
                + "fi\n"
                + "printf 'ConId\\n1\\n' > \"$out_csv\"\n");

    long beforeMs = System.currentTimeMillis();
    RunResult result = runScript(scriptDir, fakeBin, "sys/pass@localhost:1521/ORCLCDB");
    long afterMs = System.currentTimeMillis();

    assertNotEquals("Partial failure must still exit non-zero", 0, result.exitCode);
    assertEquals(8, Files.readAllLines(callLog, UTF_8).size());
    assertTrue("Expected [ERROR] in stderr:\n" + result.stderr, result.stderr.contains("[ERROR]"));
    assertTrue(
        "Expected spooled ORA-00942 on stderr before CSV deletion:\n" + result.stderr,
        result.stderr.contains("ORA-00942: table or view does not exist"));
    assertFalse(
        "Connection string/password must not appear in output:\n" + result.output,
        result.output.contains("sys/pass@"));

    Path zipPath = scriptDir.resolve("oracle_assessment_tco.zip");
    assertTrue("Partial failure should keep usable extracts in ZIP", Files.exists(zipPath));

    Set<String> expected =
        new HashSet<>(
            Arrays.asList(
                "used-space-details.csv",
                "osstat.csv",
                "cell-config.csv",
                "db-info.csv",
                "app-schemas-pdbs.csv",
                "compilerworks-metadata.yaml"));
    assertEquals(expected, readZipEntries(zipPath));
    assertFalse(Files.exists(scriptDir.resolve("out/sys-metric-history.csv")));
    assertFalse(Files.exists(scriptDir.resolve("out/segment-stats.csv")));

    String metadata = readZipEntryText(zipPath, "compilerworks-metadata.yaml");
    assertMetadataValid(metadata, beforeMs, afterMs);
  }

  @Test
  public void packagedSqlLayout_allSucceed_exitsZeroWithRealTimestamp() throws Exception {
    Path scriptDir = setupPackagedLayout();
    Path callLog = temp.newFile("success-calls.log").toPath();
    Files.write(callLog, new byte[0]);
    Path fakeBin =
        writeFakeSqlplus(
            callLog,
            "if [ \"$1\" != '-s' ] || [ \"$2\" != '-L' ]; then\n"
                + "  echo \"Unexpected flags: $1 $2\" >&2\n"
                + "  exit 2\n"
                + "fi\n"
                + "arg4=\"${4#@}\"\n"
                + "if ! grep -q 'WHENEVER SQLERROR EXIT 1;' \"$arg4\" || ! grep -q 'WHENEVER OSERROR EXIT 1;' \"$arg4\"; then\n"
                + "  echo 'Script missing WHENEVER SQLERROR/OSERROR EXIT' >&2\n"
                + "  exit 3\n"
                + "fi\n"
                + "if [ \"$#\" -eq 4 ]; then\n"
                + "  if ! grep -q 'SELECT 1 FROM DUAL;' \"$arg4\"; then\n"
                + "    echo 'Pre-flight check missing SELECT 1 FROM DUAL;' >&2\n"
                + "    exit 4\n"
                + "  fi\n"
                + "  exit 0\n"
                + "fi\n"
                + "out_csv=\"$6\"\n"
                + "if [[ \"$out_csv\" == *sys-metric-history.csv ]]; then\n"
                + "  : > \"$out_csv\"\n"
                + "else\n"
                + "  printf 'ConId\\n1\\n' > \"$out_csv\"\n"
                + "fi\n");

    long beforeMs = System.currentTimeMillis();
    RunResult result = runScript(scriptDir, fakeBin, "sys/pass@localhost:1521/ORCLCDB");
    long afterMs = System.currentTimeMillis();

    assertEquals("Expected exit 0 when all queries succeed:\n" + result.output, 0, result.exitCode);
    assertEquals(8, Files.readAllLines(callLog, UTF_8).size());
    assertFalse(
        "Connection string/password must not appear in output:\n" + result.output,
        result.output.contains("sys/pass@"));

    Path zipPath = scriptDir.resolve("oracle_assessment_tco.zip");
    assertTrue(Files.exists(zipPath));

    Set<String> expected = new HashSet<>(EXPECTED_CSVS);
    expected.add("compilerworks-metadata.yaml");
    assertEquals(expected, readZipEntries(zipPath));

    String metadata = readZipEntryText(zipPath, "compilerworks-metadata.yaml");
    assertMetadataValid(metadata, beforeMs, afterMs);
  }

  @Test
  public void missingSqlFile_countsAsFailure() throws Exception {
    Path scriptDir = setupPackagedLayout();
    Files.delete(scriptDir.resolve("sql/awr/segment-stats.sql"));
    Path callLog = temp.newFile("missing-calls.log").toPath();
    Files.write(callLog, new byte[0]);
    Path fakeBin =
        writeFakeSqlplus(
            callLog,
            "if [ \"$#\" -eq 4 ]; then\n"
                + "  exit 0\n"
                + "fi\n"
                + "out_csv=\"$6\"\n"
                + "printf 'ConId\\n1\\n' > \"$out_csv\"\n");

    RunResult result = runScript(scriptDir, fakeBin, "sys/pass@localhost:1521/ORCLCDB");

    assertNotEquals("Missing SQL file must cause non-zero exit", 0, result.exitCode);
    assertEquals(7, Files.readAllLines(callLog, UTF_8).size());
    assertTrue(
        "Expected missing file error in stderr:\n" + result.stderr,
        result.stderr.contains("segment-stats.sql") && result.stderr.contains("[ERROR]"));

    Path zipPath = scriptDir.resolve("oracle_assessment_tco.zip");
    assertTrue(Files.exists(zipPath));
    Set<String> entries = readZipEntries(zipPath);
    assertFalse(entries.contains("segment-stats.csv"));
    assertEquals(7, entries.size());
  }

  private Path setupSourceCheckoutLayout() throws IOException {
    Path fakeRepo = temp.newFolder("src-repo").toPath();
    Path oracleDir = fakeRepo.resolve("migration-discovery-scripts/oracle");
    Files.createDirectories(oracleDir);
    copyOracleScripts(oracleDir);
    Files.createSymbolicLink(fakeRepo.resolve("dumper"), repoRoot.resolve("dumper"));
    return oracleDir;
  }

  private Path setupPackagedLayout() throws IOException {
    Path oracleDir = temp.newFolder("pkg-oracle").toPath();
    copyOracleScripts(oracleDir);
    Path sqlDir = oracleDir.resolve("sql");
    try (Stream<Path> walk = Files.walk(oracleStatsCdbDir)) {
      for (Path src : (Iterable<Path>) walk::iterator) {
        Path dest = sqlDir.resolve(oracleStatsCdbDir.relativize(src));
        if (Files.isDirectory(src)) {
          Files.createDirectories(dest);
        } else {
          Files.copy(src, dest);
        }
      }
    }
    return oracleDir;
  }

  private void copyOracleScripts(Path destDir) throws IOException {
    for (String name : Arrays.asList("tco_discovery.sh", "export.sql", "spinner.sh")) {
      Path src = sourceOracleDir.resolve(name);
      Path dst = destDir.resolve(name);
      Files.copy(src, dst);
      if (name.endsWith(".sh")) {
        dst.toFile().setExecutable(true);
      }
    }
  }

  private Path writeFakeSqlplus(Path callLog, String scriptBody) throws IOException {
    Path binDir = temp.newFolder("fakebin").toPath();
    Path sqlplus = binDir.resolve("sqlplus");
    String content =
        "#!/bin/bash\n"
            + "printf '%s\\n' \"$*\" >> '"
            + callLog.toAbsolutePath()
            + "'\n"
            + scriptBody;
    Files.write(sqlplus, content.getBytes(UTF_8));
    sqlplus.toFile().setExecutable(true);
    return binDir;
  }

  private RunResult runScript(Path scriptDir, Path fakeBin, String conn)
      throws IOException, InterruptedException {
    ProcessBuilder pb = new ProcessBuilder("./tco_discovery.sh", conn);
    pb.directory(scriptDir.toFile());
    String pathEnv = System.getenv("PATH");
    pb.environment().put("PATH", fakeBin + (pathEnv != null ? ":" + pathEnv : ""));

    Path stdoutFile = temp.newFile("tco-stdout.log").toPath();
    Path stderrFile = temp.newFile("tco-stderr.log").toPath();
    pb.redirectOutput(stdoutFile.toFile());
    pb.redirectError(stderrFile.toFile());

    Process process = pb.start();
    process.getOutputStream().close();
    assertTrue("tco_discovery.sh timed out", process.waitFor(30, TimeUnit.SECONDS));
    String stdout = new String(Files.readAllBytes(stdoutFile), StandardCharsets.UTF_8);
    String stderr = new String(Files.readAllBytes(stderrFile), StandardCharsets.UTF_8);
    return new RunResult(process.exitValue(), stdout, stderr);
  }

  private static void assertMetadataValid(String metadata, long beforeMs, long afterMs) {
    assertTrue(metadata, metadata.contains("format: \"oracle_assessment_tco.zip\""));
    assertTrue(
        metadata,
        metadata.contains(
            "arguments: \"ConnectorArguments{connector=oracle-stats, assessment=true}\""));
    Matcher m = Pattern.compile("(?m)^timestamp:\\s*(\\d+)\\s*$").matcher(metadata);
    assertTrue("Missing numeric timestamp in:\n" + metadata, m.find());
    long ts = Long.parseLong(m.group(1));
    assertNotEquals("Hardcoded 2024 timestamp must not be used", 1721846085350L, ts);
    long lower = (beforeMs / 1000L) * 1000L;
    assertTrue(
        "Timestamp " + ts + " outside [" + lower + ", " + (afterMs + 1000L) + "]",
        ts >= lower && ts <= afterMs + 1000L);
  }

  private static Set<String> readZipEntries(Path zipPath) throws IOException {
    Set<String> names = new HashSet<>();
    try (ZipFile zf = new ZipFile(zipPath.toFile())) {
      Enumeration<? extends ZipEntry> entries = zf.entries();
      while (entries.hasMoreElements()) {
        names.add(entries.nextElement().getName());
      }
    }
    return names;
  }

  private static String readZipEntryText(Path zipPath, String entryName) throws IOException {
    try (ZipFile zf = new ZipFile(zipPath.toFile())) {
      ZipEntry entry = zf.getEntry(entryName);
      assertTrue("Missing zip entry " + entryName, entry != null);
      ByteArrayOutputStream baos = new ByteArrayOutputStream();
      try (InputStream in = zf.getInputStream(entry)) {
        byte[] buf = new byte[1024];
        int n;
        while ((n = in.read(buf)) != -1) {
          baos.write(buf, 0, n);
        }
      }
      return new String(baos.toByteArray(), UTF_8);
    }
  }

  private static Path findRepoRoot() {
    Path dir = Paths.get("").toAbsolutePath();
    while (dir != null) {
      if (Files.isRegularFile(dir.resolve("migration-discovery-scripts/oracle/tco_discovery.sh"))) {
        return dir;
      }
      dir = dir.getParent();
    }
    throw new IllegalStateException("Could not locate repository root from working directory");
  }

  private static final class RunResult {
    final int exitCode;
    final String stdout;
    final String stderr;
    final String output;

    RunResult(int exitCode, String stdout, String stderr) {
      this.exitCode = exitCode;
      this.stdout = stdout;
      this.stderr = stderr;
      this.output = stdout + stderr;
    }
  }
}
