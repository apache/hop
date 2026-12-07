/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.hop.projects.project;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

/** The configuration file picked in the project dialog is stored relative to the home folder. */
class ProjectDialogConfigFileTest {

  @Test
  void aFileInTheHomeFolder() {
    assertEquals(
        "project-config.json",
        ProjectDialog.toRelativeConfigFile("/home/p", "/home/p/project-config.json", "/"));
  }

  @Test
  void aFileInASubfolder() {
    assertEquals(
        "config/project-config.json",
        ProjectDialog.toRelativeConfigFile("/home/p", "/home/p/config/project-config.json", "/"));
  }

  @Test
  void aHomeFolderEndingInASeparator() {
    assertEquals(
        "project-config.json",
        ProjectDialog.toRelativeConfigFile("/home/p/", "/home/p/project-config.json", "/"));
  }

  @Test
  void windowsBackslashesBecomeForwardSlashes() {
    assertEquals(
        "config/project-config.json",
        ProjectDialog.toRelativeConfigFile(
            "C:\\hop\\p", "C:\\hop\\p\\config\\project-config.json", "\\"));
  }

  @Test
  void aFileOutsideTheHomeFolderIsRefused() {
    assertNull(
        ProjectDialog.toRelativeConfigFile("/home/p", "/elsewhere/project-config.json", "/"));
  }
}
