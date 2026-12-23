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
package com.google.edwmigration.dumper.application.dumper.connector.snowflake;

import static com.google.common.base.CaseFormat.UPPER_CAMEL;
import static com.google.common.base.CaseFormat.UPPER_UNDERSCORE;
import static com.google.common.base.Preconditions.checkNotNull;
import static com.google.edwmigration.dumper.application.dumper.ConnectorArguments.OPT_HOST;
import static com.google.edwmigration.dumper.application.dumper.ConnectorArguments.OPT_ROLE;
import static com.google.edwmigration.dumper.application.dumper.ConnectorArguments.OPT_WAREHOUSE;
import static com.google.edwmigration.dumper.application.dumper.connector.JdbcUrlComponents.DELIMITERS_WITH_FRAGMENT;
import static com.google.edwmigration.dumper.application.dumper.connector.JdbcUrlComponents.checkUrlComponent;
import static java.nio.charset.StandardCharsets.UTF_8;

import com.google.common.base.CharMatcher;
import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableSet;
import com.google.edwmigration.dumper.application.dumper.ConnectorArguments;
import com.google.edwmigration.dumper.application.dumper.MetadataDumperUsageException;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentDriver;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentHostUnlessUrl;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentJDBCUri;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentPassword;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentPrivateKeyFile;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentPrivateKeyPassword;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsArgumentUser;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsInput;
import com.google.edwmigration.dumper.application.dumper.annotations.RespectsInputs;
import com.google.edwmigration.dumper.application.dumper.connector.AbstractJdbcConnector;
import com.google.edwmigration.dumper.application.dumper.connector.Connector;
import com.google.edwmigration.dumper.application.dumper.handle.Handle;
import com.google.edwmigration.dumper.application.dumper.handle.JdbcHandle;
import com.google.edwmigration.dumper.application.dumper.jdbc.DriverDataSource;
import java.io.UnsupportedEncodingException;
import java.net.URLDecoder;
import java.sql.Driver;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Properties;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import javax.annotation.CheckForNull;
import javax.annotation.Nonnull;
import javax.sql.DataSource;

/** @author shevek */
@RespectsArgumentHostUnlessUrl
@RespectsArgumentUser
@RespectsArgumentPassword
@RespectsArgumentPrivateKeyFile
@RespectsArgumentPrivateKeyPassword
@RespectsInputs({
  // Although RespectsInput is @Repeatable, errorprone fails on it.
  @RespectsInput(
      order = 450,
      arg = ConnectorArguments.OPT_ROLE,
      description = "The Snowflake role to use for authorization."),
  @RespectsInput(
      order = 500,
      arg = ConnectorArguments.OPT_WAREHOUSE,
      description = "The Snowflake warehouse to use for processing metadata queries.")
})
@RespectsArgumentDriver
@RespectsArgumentJDBCUri
public abstract class AbstractSnowflakeConnector extends AbstractJdbcConnector {

  static final String OCSP_FAIL_OPEN_PROPERTY = "ocspFailOpen";
  static final String OCSP_FAIL_OPEN_SYSTEM_PROPERTY = "net.snowflake.jdbc.ocspFailOpen";
  private static final ImmutableSet<String> OCSP_DISABLING_PROPERTIES =
      ImmutableSet.of("disableOCSPChecks", "insecureMode");
  private static final Pattern UNQUOTED_IDENTIFIER_PATTERN =
      Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*");

  public AbstractSnowflakeConnector(@Nonnull String name) {
    super(name);
  }

  @Nonnull
  @Override
  public abstract String getDescription();

  @Nonnull
  @Override
  public final Handle open(@Nonnull ConnectorArguments arguments) throws SQLException {
    Properties properties = dataSourceProperties(arguments);
    String url = getUrlFromArguments(arguments);
    DataSource dataSource = new DriverDataSource(newDriver(arguments), url, properties);
    if (arguments.isAssessment()) {
      JdbcHandle handle = new JdbcHandle(dataSource);
      String actualDatabase = handle.queryForString("USE DATABASE SNOWFLAKE;");
      checkNotNull(actualDatabase, "The argument object is NULL");
      return handle;
    } else {
      String databaseName =
          arguments.getDatabases().isEmpty()
              ? "SNOWFLAKE"
              : sanitizeDatabaseName(arguments.getDatabases().get(0));
      JdbcHandle handle = new JdbcHandle(dataSource);
      setCurrentDatabase(databaseName, handle);
      return handle;
    }
  }

  @Override
  public final void validate(@Nonnull ConnectorArguments arguments) {
    if (arguments.isPasswordFlagProvided() && arguments.isPrivateKeyFileProvided()) {
      throw SnowflakeUsageException.mixedAuthentication();
    }
    validateForConnector(arguments);
  }

  /**
   * Called by {@link #validate} to perform connector-specific checks.
   *
   * <p>Subclasses should override this with logic to run after the common validation for Snowflake.
   *
   * @param arguments User-provided arguments of the Dumper run.
   */
  protected abstract void validateForConnector(@Nonnull ConnectorArguments arguments);

  @Nonnull
  private Driver newDriver(@Nonnull ConnectorArguments arguments) throws SQLException {
    return newDriver(arguments.getDriverPaths(), "net.snowflake.client.jdbc.SnowflakeDriver");
  }

  @Nonnull
  static Properties dataSourceProperties(@Nonnull ConnectorArguments arguments)
      throws SQLException {
    String user = arguments.getUserOrFail();
    Properties properties;
    if (arguments.isPrivateKeyFileProvided()) {
      properties = createPrivateKeyProperties(arguments, user);
    } else {
      properties = createUserPasswordProperties(arguments, user);
    }

    // Since version 4.4.0 the driver checks certificate revocation (OCSP) only when ocspFailOpen
    // is set. Keep the mode that was the driver's default before, unless the user chose one.
    if (!choosesRevocationCheckMode(arguments.getUri())) {
      properties.put(OCSP_FAIL_OPEN_PROPERTY, "true");
    }
    return properties;
  }

  /**
   * Tells whether the user already decided how the driver checks certificate revocation: with the
   * driver's system property, or in the JDBC URL by setting {@code ocspFailOpen} or by turning the
   * checks off. Properties passed to the driver override the URL, so nothing is added then.
   */
  static boolean choosesRevocationCheckMode(@CheckForNull String url) {
    if (System.getProperty(OCSP_FAIL_OPEN_SYSTEM_PROPERTY) != null) {
      return true;
    }
    if (url == null) {
      return false;
    }
    int queryStart = url.indexOf('?');
    if (queryStart < 0) {
      return false;
    }
    String query = url.substring(queryStart + 1);
    int fragmentStart = query.indexOf('#');
    if (fragmentStart >= 0) {
      query = query.substring(0, fragmentStart);
    }

    // Read the query the way the driver does: it ignores a parameter that is not exactly
    // "name=value", decodes percent-escapes in both parts, compares names without regard to case,
    // and reads "true" and "on" as true.
    for (String parameter : query.split("&")) {
      String[] nameAndValue = parameter.split("=");
      if (nameAndValue.length != 2) {
        continue;
      }
      String name = decodeUrlComponent(nameAndValue[0]);
      String value = decodeUrlComponent(nameAndValue[1]);
      if (OCSP_FAIL_OPEN_PROPERTY.equalsIgnoreCase(name)) {
        return true;
      }
      for (String disablingProperty : OCSP_DISABLING_PROPERTIES) {
        if (disablingProperty.equalsIgnoreCase(name)
            && ("true".equalsIgnoreCase(value) || "on".equalsIgnoreCase(value))) {
          return true;
        }
      }
    }
    return false;
  }

  /** Decodes percent-escapes; a malformed escape is left as it is for the driver to reject. */
  private static String decodeUrlComponent(@Nonnull String component) {
    try {
      return URLDecoder.decode(component, UTF_8.name());
    } catch (IllegalArgumentException | UnsupportedEncodingException e) {
      return component;
    }
  }

  private static Properties createUserPasswordProperties(
      @Nonnull ConnectorArguments arguments, @Nonnull String user) {
    Properties properties = new Properties();

    properties.put("user", user);
    if (arguments.isPasswordFlagProvided()) {
      properties.put("password", arguments.getPasswordOrPrompt());
    }
    // Set default authenticator only if url is not provided to allow user overriding it
    if (arguments.getUri() == null) {
      properties.put("authenticator", "username_password_mfa");
    }
    return properties;
  }

  private static Properties createPrivateKeyProperties(
      @Nonnull ConnectorArguments arguments, @Nonnull String user) {
    Properties properties = new Properties();
    properties.put("user", user);

    properties.put("private_key_file", arguments.getPrivateKeyFile());
    if (arguments.getPrivateKeyPassword() != null) {
      properties.put("private_key_pwd", arguments.getPrivateKeyPassword());
    }
    return properties;
  }

  @Nonnull
  private String getUrlFromArguments(@Nonnull ConnectorArguments arguments) {
    String url = arguments.getUri();
    if (url != null) {
      return url;
    }

    StringBuilder buf = new StringBuilder("jdbc:snowflake://");
    String host = arguments.getHost("host.snowflakecomputing.com");
    buf.append(checkUrlComponent(OPT_HOST, host, DELIMITERS_WITH_FRAGMENT)).append("/");
    // FWIW we can/should totally use a Properties object here and pass it to
    // DriverDataSource rather than messing with the URL.
    List<String> optionalArguments = new ArrayList<>();
    if (arguments.getWarehouse() != null) {
      optionalArguments.add(
          "warehouse="
              + checkUrlComponent(
                  OPT_WAREHOUSE, arguments.getWarehouse(), DELIMITERS_WITH_FRAGMENT));
    }
    if (arguments.getRole() != null) {
      optionalArguments.add(
          "role=" + checkUrlComponent(OPT_ROLE, arguments.getRole(), DELIMITERS_WITH_FRAGMENT));
    }
    if (!optionalArguments.isEmpty()) {
      buf.append("?").append(Joiner.on("&").join(optionalArguments));
    }
    return buf.toString();
  }

  private void setCurrentDatabase(@Nonnull String databaseName, @Nonnull JdbcHandle handle)
      throws SQLException, MetadataDumperUsageException {
    String currentDatabase = handle.queryForString(String.format("USE DATABASE %s;", databaseName));
    if (currentDatabase == null) {
      List<String> names = handle.queryStringColumn("SHOW DATABASES", "name");
      throw unrecognizedDatabase(databaseName, () -> names);
    }
  }

  @Nonnull
  static MetadataDumperUsageException unrecognizedDatabase(
      @Nonnull String database, @Nonnull Supplier<List<String>> availableDatabases) {
    List<String> names = availableDatabases.get();
    String joinedNames = String.join(", ", names);
    String message =
        String.format("Database name not found %s, use one of: %s", database, joinedNames);

    return new MetadataDumperUsageException(message);
  }

  /**
   * Returns the database name as a Snowflake identifier for use in SQL.
   *
   * <p>A name that is a valid unquoted identifier is returned without quotes, so it resolves
   * case-insensitively as before. Any other name is returned as a quoted identifier: an unquoted
   * input is upper-cased first, as Snowflake does for unquoted identifiers, while a name given in
   * double quotes keeps its case.
   *
   * <p>Double quotes are accepted only as one pair around the whole name. An empty name, a name
   * with a quote on one side only and a name with a quote inside are rejected.
   */
  @Nonnull
  static String sanitizeDatabaseName(@Nonnull String databaseName) {
    int lengthWithQuotes = databaseName.length() + 2;
    int maxLength = 255;
    if (lengthWithQuotes > maxLength) {
      throw new MetadataDumperUsageException(
          String.format(
              "The provided database name has %d characters, which is longer than the maximum allowed number %d for Snowflake identifiers.",
              lengthWithQuotes, maxLength));
    }
    CharMatcher doubleQuoteMatcher = CharMatcher.is('"');
    boolean isQuoted =
        databaseName.length() >= 2 && databaseName.startsWith("\"") && databaseName.endsWith("\"");
    String trimmedName =
        isQuoted ? databaseName.substring(1, databaseName.length() - 1) : databaseName;
    if (doubleQuoteMatcher.matchesAnyOf(trimmedName)) {
      throw new MetadataDumperUsageException(
          "Database name has incorrectly placed double quote(s). Aborting query.");
    }
    if (trimmedName.isEmpty()) {
      throw new MetadataDumperUsageException("Database name is empty. Aborting query.");
    }
    if (UNQUOTED_IDENTIFIER_PATTERN.matcher(trimmedName).matches()) {
      return trimmedName;
    }
    String name = isQuoted ? trimmedName : trimmedName.toUpperCase(Locale.ROOT);
    return "\"" + name + "\"";
  }

  static String describeAsDelegate(Connector connector, String baseName) {
    String summary = String.format("* %s - %s\n", connector.getName(), connector.getDescription());
    String details = String.format("%8s[same options as '%s']\n", "", baseName);
    return summary + details;
  }

  static String columnOf(Enum<?> enumValue) {
    String name = enumValue.name();
    return UPPER_CAMEL.to(UPPER_UNDERSCORE, name);
  }
}
