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

package org.apache.hop.pipeline.transforms.uniquerowsbyhashset;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.math.BigDecimal;
import java.net.InetAddress;
import java.sql.Timestamp;
import java.text.SimpleDateFormat;
import java.util.Date;
import org.junit.jupiter.api.Test;

class RowKeyTest {

  @Test
  void testHashCodeCalculationsandEquals() throws Exception {
    Object[] arr1 = new Object[9];
    arr1[0] = true;

    SimpleDateFormat sdf = new SimpleDateFormat("dd/M/yyyy");
    String dateInString = "1/1/2018";
    Date dateObj = sdf.parse(dateInString);
    arr1[1] = dateObj;
    arr1[2] = 5.1;
    arr1[3] = "test";
    arr1[4] = 123L;
    arr1[5] = new BigDecimal(123.1);

    byte[] bBinary = new byte[2];
    bBinary[0] = 1;
    bBinary[1] = 0;
    arr1[6] = bBinary;

    Timestamp timestampObj = Timestamp.valueOf("2018-01-01 10:10:10.000000000");
    arr1[7] = timestampObj;

    byte[] ipAddr = {127, 0, 0, 1};
    InetAddress addrObj = InetAddress.getByAddress(ipAddr);
    arr1[8] = addrObj;

    UniqueRowsByHashSetData uniqueRowsObj = new UniqueRowsByHashSetData();
    uniqueRowsObj.fieldnrs = new int[0];
    uniqueRowsObj.storeValues = false;
    RowKey rowKey1 = new RowKey(arr1, uniqueRowsObj);
    assertEquals(rowKey1.hashCode(), -227281350);
    // Without stored values only the hash code tells rows apart
    assertEquals(rowKey1, new RowKey(new Object[0], uniqueRowsObj));

    uniqueRowsObj.storeValues = true;
    RowKey rowKey2 = new RowKey(arr1, uniqueRowsObj);
    assertNotEquals(rowKey2, rowKey1);

    RowKey rowKey3 = new RowKey(arr1, uniqueRowsObj);
    assertEquals(rowKey2, rowKey3);
  }

  @Test
  void aRowKeyIsNeverEqualToAnotherType() {
    UniqueRowsByHashSetData data = new UniqueRowsByHashSetData();
    data.fieldnrs = new int[0];
    data.storeValues = false;
    RowKey withoutValues = new RowKey(new Object[0], data);
    data.storeValues = true;
    RowKey withValues = new RowKey(new Object[0], data);

    Object text = "not a row key";
    assertNotEquals(withoutValues, text);
    assertNotEquals(withValues, text);
  }
}
