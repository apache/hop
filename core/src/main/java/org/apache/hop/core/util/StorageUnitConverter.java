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
 *
 */

package org.apache.hop.core.util;

import java.math.BigDecimal;
import org.apache.commons.io.FileUtils;

public class StorageUnitConverter {

  /**
   * Converts byte count to the human readable representation. The size is rounded to nearest
   * X-byte.
   *
   * <p>For example: 13.1MB in byte count will return 13MB and 13.9MB in byte count wil return 13MB.
   *
   * <p>Supported types: EB, PB, TB, GB, MB, KB or B (for bytes).
   *
   * @param byteCount
   * @return human reabable display size
   */
  public String byteCountToDisplaySize(long byteCount) {
    String spacedDisplaySize = FileUtils.byteCountToDisplaySize(byteCount);
    return spacedDisplaySize.replace("bytes", "B").replace(" ", "");
  }

  /**
   * Convert human human readable file size format to byte equivalent.
   *
   * <p>Accepted units:
   *
   * <ul>
   *   <li>B - Bytes
   *   <li>KB - Kilobytes
   *   <li>MB - Megabytes
   *   <li>GB - Gigabytes
   * </ul>
   *
   * Example display sizes: <br>
   * "5MB" <br>
   * "123B" <br>
   * "1.5GB" <br>
   * "1,5GB"
   *
   * @param displaySize human readable size format
   * @return total number of bytes
   */
  public long displaySizeToByteCount(String displaySize) {
    // replace "," for int'l decimal convention
    String text = (displaySize == null) ? "" : displaySize.replace(",", ".");
    // The first run of digits and dots that a unit follows
    int start = 0;
    while (start < text.length()) {
      int end = start;
      while (end < text.length() && isNumberCharacter(text.charAt(end))) {
        end++;
      }
      if (end == start) {
        start++;
        continue;
      }
      int power = unitPower(text, end);
      if (power >= 0) {
        BigDecimal bytes = new BigDecimal(text.substring(start, end));
        return bytes.multiply(BigDecimal.valueOf(1024).pow(power)).longValue();
      }
      start = end;
    }
    return -1;
  }

  private static boolean isNumberCharacter(char c) {
    return (c >= '0' && c <= '9') || c == '.';
  }

  /** The power of 1024 of the unit at a position: 0 to 3 for B, KB, MB and GB in any case. */
  private static int unitPower(String text, int index) {
    if (index >= text.length()) {
      return -1;
    }
    char first = Character.toUpperCase(text.charAt(index));
    if (first == 'B') {
      return 0;
    }
    int power = "KMG".indexOf(first) + 1;
    boolean bytesFollow =
        index + 1 < text.length() && Character.toUpperCase(text.charAt(index + 1)) == 'B';
    return power > 0 && bytesFollow ? power : -1;
  }
}
