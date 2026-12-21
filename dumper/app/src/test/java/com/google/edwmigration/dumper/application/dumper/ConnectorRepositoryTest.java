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
import static org.junit.Assert.assertTrue;

import com.google.common.collect.Ordering;
import com.google.edwmigration.dumper.application.dumper.connector.Connector;
import java.util.List;
import java.util.stream.Collectors;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class ConnectorRepositoryTest {

  @Test
  public void loadSortedByClassName_isSortedByClassName() {
    List<String> classNames =
        ConnectorRepository.loadSortedByClassName().stream()
            .map(connector -> connector.getClass().getName())
            .collect(Collectors.toList());

    assertTrue(classNames.size() > 30);
    assertTrue(Ordering.natural().isOrdered(classNames));
  }

  @Test
  public void getAllConnectors_followsClassNameOrder() {
    List<String> expected =
        ConnectorRepository.loadSortedByClassName().stream()
            .map(Connector::getName)
            .map(String::toLowerCase)
            .distinct()
            .collect(Collectors.toList());

    assertEquals(expected, ConnectorRepository.getInstance().getAllNames().asList());
  }
}
