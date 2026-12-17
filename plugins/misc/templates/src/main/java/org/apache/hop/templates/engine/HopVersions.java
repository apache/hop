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

package org.apache.hop.templates.engine;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.HopVersionProvider;
import org.apache.hop.templates.model.HopVersionRange;

/** Compares versions such as {@code 2.21.0}, {@code 2.21.0-SNAPSHOT} and {@code 1.0}. */
public final class HopVersions {

  private HopVersions() {}

  /** The version of the running Hop, or {@code null} when it is not known (a development run). */
  public static String current() {
    String[] versions = new HopVersionProvider().getVersion();
    if (versions != null && versions.length > 0 && StringUtils.isNotBlank(versions[0])) {
      return versions[0].trim();
    }
    return StringUtils.trimToNull(System.getProperty("hop.version"));
  }

  /**
   * Numeric parts first; a version with a qualifier ({@code -SNAPSHOT}, {@code -rc1}) comes before
   * the same version without one. Qualifiers compare as text.
   */
  public static int compare(String a, String b) {
    String[] partsA = split(a);
    String[] partsB = split(b);
    List<Integer> numbersA = numbers(partsA[0]);
    List<Integer> numbersB = numbers(partsB[0]);
    for (int i = 0; i < Math.max(numbersA.size(), numbersB.size()); i++) {
      int x = i < numbersA.size() ? numbersA.get(i) : 0;
      int y = i < numbersB.size() ? numbersB.get(i) : 0;
      if (x != y) {
        return Integer.compare(x, y);
      }
    }
    if (partsA[1].isEmpty() || partsB[1].isEmpty()) {
      return partsA[1].isEmpty() ? (partsB[1].isEmpty() ? 0 : 1) : -1;
    }
    return partsA[1].compareToIgnoreCase(partsB[1]);
  }

  /**
   * True when {@code hopVersion} lies in {@code range}. An unknown Hop version, a blank bound or a
   * missing range always fits. A development build ({@code 2.21.0-SNAPSHOT}) counts as the release
   * it leads to, so a template for {@code min: 2.21.0} can be tried before the release.
   */
  public static boolean fits(String hopVersion, HopVersionRange range) {
    if (StringUtils.isBlank(hopVersion) || range == null) {
      return true;
    }
    String release = split(hopVersion)[0];
    if (StringUtils.isNotBlank(range.getMin()) && compare(release, range.getMin()) < 0) {
      return false;
    }
    return StringUtils.isBlank(range.getMax()) || compare(release, range.getMax()) <= 0;
  }

  private static String[] split(String version) {
    String v = StringUtils.trimToEmpty(version);
    int dash = v.indexOf('-');
    return dash < 0 ? new String[] {v, ""} : new String[] {v.substring(0, dash), v.substring(dash)};
  }

  private static List<Integer> numbers(String version) {
    List<Integer> numbers = new ArrayList<>();
    for (String part : version.split("\\.")) {
      String digits = part.replaceAll("\\D.*$", "");
      numbers.add(
          digits.isEmpty() ? 0 : Integer.parseInt(digits.length() > 9 ? "999999999" : digits));
    }
    return numbers;
  }
}
