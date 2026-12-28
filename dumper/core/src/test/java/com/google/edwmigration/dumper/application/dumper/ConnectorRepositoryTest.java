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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;

import com.google.edwmigration.dumper.application.dumper.connector.AbstractConnector;
import com.google.edwmigration.dumper.application.dumper.connector.Connector;
import com.google.edwmigration.dumper.application.dumper.handle.Handle;
import com.google.edwmigration.dumper.application.dumper.task.Task;
import java.time.Clock;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nonnull;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ConnectorRepositoryTest {

  private abstract static class StubConnector extends AbstractConnector {
    StubConnector(String name) {
      super(name);
    }

    @Nonnull
    @Override
    public String getDefaultFileName(boolean isAssessment, Clock clock) {
      return getName() + ".zip";
    }

    @Override
    public void addTasksTo(
        @Nonnull List<? super Task<?>> out, @Nonnull ConnectorArguments arguments) {}

    @Nonnull
    @Override
    public Handle open(@Nonnull ConnectorArguments arguments) {
      return () -> {};
    }
  }

  private static final class AlphaConnector extends StubConnector {
    AlphaConnector() {
      super("Z-Alpha");
    }
  }

  private static final class BetaConnector extends StubConnector {
    BetaConnector() {
      super("M-Beta");
    }
  }

  private static final class ZetaConnector extends StubConnector {
    ZetaConnector() {
      super("A-Zeta");
    }
  }

  @Test
  public void sortByClassName_sortsUnsortedConnectorsByClassName() {
    Connector zeta = new ZetaConnector();
    Connector alpha = new AlphaConnector();
    Connector beta = new BetaConnector();

    List<Connector> sorted = ConnectorRepository.sortByClassName(Arrays.asList(zeta, beta, alpha));

    assertEquals(Arrays.asList(alpha, beta, zeta), sorted);
  }

  @Test
  public void constructor_ordersConnectorsByClassNameRegardlessOfDiscoveryOrNameOrder() {
    Connector zeta = new ZetaConnector();
    Connector alpha = new AlphaConnector();
    Connector beta = new BetaConnector();

    ConnectorRepository repository = new ConnectorRepository(Arrays.asList(zeta, alpha, beta));

    assertEquals(Arrays.asList("z-alpha", "m-beta", "a-zeta"), repository.getAllNames().asList());
    assertEquals(Arrays.asList(alpha, beta, zeta), repository.getAllConnectors().asList());
    assertSame(alpha, repository.getByName("z-alpha"));
    assertSame(zeta, repository.getByName("A-ZETA"));
  }
}
