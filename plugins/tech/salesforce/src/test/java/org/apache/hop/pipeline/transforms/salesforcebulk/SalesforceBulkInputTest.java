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

package org.apache.hop.pipeline.transforms.salesforcebulk;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engines.local.LocalPipelineEngine;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class SalesforceBulkInputTest {

  @BeforeAll
  static void setUpHop() throws Exception {
    HopEnvironment.init();
  }

  @Test
  void readsEveryPageAndKeepsRowsWithOnlyNulls() throws Exception {
    PagedClient client = new PagedClient("Id,Phone\n001A,555\n,\n", "Id,Phone\n001C,\n\"\",\"\"\n");
    Harness transform = run(client, "0", "Id", "Phone");

    assertEquals(Arrays.asList(null, "page2"), client.locators);
    assertEquals(4, transform.output.size());
    assertArrayEquals(new Object[] {"001A", "555"}, head(transform.output.get(0), 2));
    assertArrayEquals(new Object[] {null, null}, head(transform.output.get(1), 2));
    assertArrayEquals(new Object[] {"001C", null}, head(transform.output.get(2), 2));
    assertArrayEquals(new Object[] {null, null}, head(transform.output.get(3), 2));
  }

  @Test
  void keepsANullValueInASingleColumnQuery() throws Exception {
    // SELECT Phone FROM Account: an account without a phone number is an empty line
    PagedClient client = new PagedClient("Phone\n555\n\n666\n");
    Harness transform = run(client, "0", "Phone");

    assertEquals(3, transform.output.size());
    assertEquals("555", transform.output.get(0)[0]);
    assertEquals(null, transform.output.get(1)[0]);
    assertEquals("666", transform.output.get(2)[0]);
  }

  @Test
  void stopsAtMaximumRowsWithoutFetchingTheNextPage() throws Exception {
    PagedClient client = new PagedClient("Id\n1\n2\n3\n", "Id\n4\n");
    Harness transform = run(client, "2", "Id");

    assertEquals(2, transform.output.size());
    assertEquals("1", transform.output.get(0)[0]);
    assertEquals("2", transform.output.get(1)[0]);
    assertEquals(Arrays.asList((String) null), client.locators);
  }

  @Test
  void appliesMaximumRowsAcrossPages() throws Exception {
    PagedClient client = new PagedClient("Id\n1\n2\n", "Id\n3\n4\n");
    Harness transform = run(client, "3", "Id");

    assertEquals(3, transform.output.size());
    assertEquals("3", transform.output.get(2)[0]);
  }

  private static Harness run(PagedClient client, String maxRows, String... columns)
      throws Exception {
    SalesforceBulkInputMeta meta = new SalesforceBulkInputMeta();
    meta.setDefault();
    meta.setSoql("SELECT " + String.join(", ", columns) + " FROM Account");
    meta.setMaxRows(maxRows);
    List<SalesforceBulkInputField> fields = new ArrayList<>();
    for (String column : columns) {
      fields.add(new SalesforceBulkInputField(column, "String"));
    }
    meta.setFields(fields);
    SalesforceBulkInputData data = new SalesforceBulkInputData();
    data.client = client;
    TransformMeta transformMeta = new TransformMeta("input", meta);
    PipelineMeta pipelineMeta = new PipelineMeta();
    pipelineMeta.setName("bulk");
    pipelineMeta.addTransform(transformMeta);
    Harness transform = new Harness(transformMeta, meta, data, pipelineMeta);
    assertTrue(transform.init());
    int calls = 0;
    while (transform.processRow()) {
      assertTrue(++calls < 100, "the transform does not stop");
    }
    transform.dispose();
    return transform;
  }

  private static Object[] head(Object[] row, int size) {
    return Arrays.copyOf(row, size);
  }

  private static final class Harness extends SalesforceBulkInput {
    private final List<Object[]> output = new ArrayList<>();

    private Harness(
        TransformMeta transformMeta,
        SalesforceBulkInputMeta meta,
        SalesforceBulkInputData data,
        PipelineMeta pipelineMeta) {
      super(transformMeta, meta, data, 0, pipelineMeta, new LocalPipelineEngine(pipelineMeta));
    }

    @Override
    public void putRow(IRowMeta rowMeta, Object[] row) {
      output.add(row);
    }
  }

  /** Returns one CSV page per call. Each page but the last points to the next one. */
  private static final class PagedClient implements SalesforceBulkClient {
    private final String[] pages;
    private final List<String> locators = new ArrayList<>();

    private PagedClient(String... pages) {
      this.pages = pages;
    }

    @Override
    public SalesforceBulkJob createQueryJob(String operation, String soql) {
      return new SalesforceBulkJob("750q", "UploadComplete", null, 0, 0);
    }

    @Override
    public SalesforceBulkJob getQueryJob(String jobId) {
      return new SalesforceBulkJob(jobId, "JobComplete", null, 0, 0);
    }

    @Override
    public SalesforceBulkQueryPage queryResults(String jobId, String locator) {
      locators.add(locator);
      int page = locator == null ? 0 : Integer.parseInt(locator.substring("page".length())) - 1;
      String next = page + 1 < pages.length ? "page" + (page + 2) : "null";
      return new SalesforceBulkQueryPage(pages[page], next);
    }

    @Override
    public void abortQueryJob(String jobId) {}

    @Override
    public SalesforceBulkJob createIngestJob(SalesforceBulkIngestRequest request) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void uploadIngestData(String jobId, byte[] csv) {
      throw new UnsupportedOperationException();
    }

    @Override
    public SalesforceBulkJob completeIngestUpload(String jobId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public SalesforceBulkJob getIngestJob(String jobId) {
      throw new UnsupportedOperationException();
    }

    @Override
    public String ingestResults(String jobId, boolean failed) {
      throw new UnsupportedOperationException();
    }

    @Override
    public void abortIngestJob(String jobId) {}

    @Override
    public void close() {}
  }
}
