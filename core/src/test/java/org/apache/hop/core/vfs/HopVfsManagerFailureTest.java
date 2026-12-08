/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.core.vfs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;

import org.apache.commons.vfs2.FileSystemException;
import org.apache.commons.vfs2.impl.DefaultFileSystemManager;
import org.apache.commons.vfs2.provider.FileProvider;
import org.apache.hop.core.exception.HopException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Adding a provider to a file system manager starts it. A manager that cannot be built or started
 * is closed again, so the providers it did start do not keep their resources.
 */
class HopVfsManagerFailureTest {

  @AfterEach
  void tearDown() {
    HopVfsNamespaces.reset();
    HopVfs.reset();
  }

  @Test
  void aManagerThatCannotBeBuiltIsClosed() {
    try (MockedConstruction<DefaultFileSystemManager> managers =
        mockConstruction(
            DefaultFileSystemManager.class,
            (manager, context) ->
                doThrow(new FileSystemException("the file provider fails"))
                    .when(manager)
                    .addProvider(eq("file"), any(FileProvider.class)))) {

      assertThrows(HopException.class, HopVfs::createFileSystemManager);

      assertEquals(1, managers.constructed().size());
      verify(managers.constructed().get(0)).close();
    }
  }

  @Test
  void aNamespaceWhoseManagerCannotStartClosesIt() throws Exception {
    DefaultFileSystemManager failing = failingToStart();
    try (MockedStatic<HopVfs> vfs = mockStatic(HopVfs.class, Mockito.CALLS_REAL_METHODS)) {
      vfs.when(HopVfs::createFileSystemManager).thenReturn(failing);

      assertThrows(HopException.class, () -> new HopVfsNamespace("cannot start"));
    }

    verify(failing).close();
  }

  @Test
  void aRebuildThatCannotStartClosesTheNewManagerAndKeepsTheCurrentOne() throws Exception {
    HopVfsNamespace namespace = new HopVfsNamespace("rebuilt");
    try {
      DefaultFileSystemManager current = namespace.getFileSystemManager();
      DefaultFileSystemManager failing = failingToStart();
      try (MockedStatic<HopVfs> vfs = mockStatic(HopVfs.class, Mockito.CALLS_REAL_METHODS)) {
        vfs.when(HopVfs::createFileSystemManager).thenReturn(failing);

        assertThrows(HopException.class, namespace::rebuild);
      }

      verify(failing).close();
      assertSame(current, namespace.getFileSystemManager());
    } finally {
      namespace.close();
    }
  }

  private static DefaultFileSystemManager failingToStart() throws FileSystemException {
    DefaultFileSystemManager manager = mock(DefaultFileSystemManager.class);
    doThrow(new FileSystemException("a provider fails to start")).when(manager).init();
    return manager;
  }
}
