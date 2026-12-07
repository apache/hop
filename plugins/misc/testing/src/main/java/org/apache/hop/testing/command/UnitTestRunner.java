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

package org.apache.hop.testing.command;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.Const;
import org.apache.hop.core.Result;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILoggingObject;
import org.apache.hop.core.logging.LogLevel;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.engine.IPipelineEngine;
import org.apache.hop.testing.PipelineUnitTest;
import org.apache.hop.testing.UnitTestResult;
import org.apache.hop.testing.util.DataSetConst;
import org.apache.hop.testing.util.UnitTestRealWrites;
import org.apache.hop.testing.util.UnitTestRealWritesException;
import org.apache.hop.testing.util.UnitTestUtil;

/** Selects the unit tests of a project and runs them one by one, as {@code hop test} does. */
public class UnitTestRunner {
  private static final Class<?> PKG = UnitTestRunner.class;

  /** How a unit test ended. */
  public enum Status {
    /** The pipeline ran and every golden data set matched. */
    PASSED,
    /** The pipeline ran, but its rows don't match a golden data set. */
    FAILED,
    /** The test could not be run, or its pipeline failed. */
    ERROR
  }

  /**
   * The result of one unit test.
   *
   * @param name the name of the unit test
   * @param pipeline the pipeline file it runs, resolved
   * @param status how it ended
   * @param durationMs how long it took
   * @param message why it failed or could not run; null when it passed
   * @param comparisons the comparisons of the golden data sets
   * @param realWrites the transforms that wrote for real
   */
  public record Outcome(
      String name,
      String pipeline,
      Status status,
      long durationMs,
      String message,
      List<UnitTestResult> comparisons,
      List<UnitTestRealWrites.RealWrite> realWrites) {}

  private final IHopMetadataProvider metadataProvider;
  private final IVariables variables;
  private final ILoggingObject parent;
  private final LogLevel logLevel;

  public UnitTestRunner(
      IHopMetadataProvider metadataProvider,
      IVariables variables,
      ILoggingObject parent,
      LogLevel logLevel) {
    this.metadataProvider = metadataProvider;
    this.variables = variables;
    this.parent = parent;
    this.logLevel = logLevel;
  }

  /**
   * The unit tests to run, by name.
   *
   * @param names the names of the tests to run; all tests when empty
   * @param target a pipeline file or a folder: only the tests of that pipeline, or of the pipelines
   *     in that folder and its subfolders; null for all
   * @throws HopException when a named test doesn't exist or the target can't be found
   */
  public List<PipelineUnitTest> select(List<String> names, String target) throws HopException {
    List<PipelineUnitTest> tests = new ArrayList<>();
    if (names != null && !names.isEmpty()) {
      for (String name : names) {
        PipelineUnitTest test = metadataProvider.getSerializer(PipelineUnitTest.class).load(name);
        if (test == null) {
          throw new HopException(BaseMessages.getString(PKG, "UnitTestRunner.UnknownTest", name));
        }
        tests.add(test);
      }
    } else {
      tests.addAll(metadataProvider.getSerializer(PipelineUnitTest.class).loadAll());
      tests.sort(Comparator.comparing(PipelineUnitTest::getName, String.CASE_INSENSITIVE_ORDER));
    }
    if (StringUtils.isEmpty(target)) {
      return tests;
    }
    try {
      FileObject file = HopVfs.getFileObject(variables.resolve(target));
      if (!file.exists()) {
        throw new HopException(BaseMessages.getString(PKG, "UnitTestRunner.NoTarget", target));
      }
      List<PipelineUnitTest> selected = new ArrayList<>();
      String folderUri = file.isFolder() ? file.getName().getURI() + "/" : null;
      for (PipelineUnitTest test : tests) {
        if (folderUri == null) {
          if (test.matchesPipelineFilename(variables, HopVfs.getFilename(file))) {
            selected.add(test);
          }
        } else {
          String pipeline = test.calculateCompletePipelineFilename(variables);
          if (StringUtils.isNotEmpty(pipeline)
              && HopVfs.getFileObject(pipeline).getName().getURI().startsWith(folderUri)) {
            selected.add(test);
          }
        }
      }
      return selected;
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(BaseMessages.getString(PKG, "UnitTestRunner.NoTarget", target), e);
    }
  }

  /** Runs one unit test with a copy of the variables. */
  public Outcome run(PipelineUnitTest test) {
    long start = System.nanoTime();
    IVariables testVariables = new Variables();
    testVariables.copyFrom(variables);
    AtomicReference<IPipelineEngine<PipelineMeta>> pipelineRef = new AtomicReference<>();
    AtomicLong pipelineErrors = new AtomicLong();
    AtomicReference<Exception> failure = new AtomicReference<>();
    List<UnitTestResult> comparisons = new ArrayList<>();
    try {
      UnitTestUtil.executeUnitTest(
          test,
          parent,
          logLevel,
          new Result(),
          metadataProvider,
          testVariables,
          (pipeline, result) -> {
            pipelineRef.set(pipeline);
            pipelineErrors.set(result.getNrErrors());
          },
          (pipeline, results) -> {
            pipelineRef.set(pipeline);
            comparisons.addAll(results);
          },
          (unitTest, pipelineMeta, e) -> failure.set(e));
    } catch (Exception e) {
      failure.set(e);
    }
    long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

    String pipelineFilename = normalize(test.calculateCompletePipelineFilename(testVariables));
    List<UnitTestRealWrites.RealWrite> realWrites =
        failure.get() == null
            ? realWrites(pipelineRef.get())
            : UnitTestRealWritesException.realWritesIn(failure.get());
    Status status;
    String message;
    if (failure.get() != null) {
      status = Status.ERROR;
      message = Const.NVL(failure.get().getMessage(), failure.get().toString()).trim();
    } else if (pipelineErrors.get() > 0) {
      status = Status.ERROR;
      message =
          BaseMessages.getString(
              PKG, "UnitTestRunner.PipelineErrors", Long.toString(pipelineErrors.get()));
    } else {
      List<String> errors = new ArrayList<>();
      for (UnitTestResult comparison : comparisons) {
        if (comparison.isError()) {
          errors.add(comparison.getComment());
        }
      }
      status = errors.isEmpty() ? Status.PASSED : Status.FAILED;
      message = errors.isEmpty() ? null : String.join("; ", errors);
    }
    return new Outcome(
        test.getName(),
        pipelineFilename,
        status,
        durationMs,
        message,
        List.copyOf(comparisons),
        realWrites);
  }

  /** The file name without "./" and "../" parts, as it is shown in the results. */
  private static String normalize(String filename) {
    if (StringUtils.isEmpty(filename)) {
      return filename;
    }
    try {
      return HopVfs.getFilename(HopVfs.getFileObject(filename));
    } catch (Exception e) {
      return filename;
    }
  }

  @SuppressWarnings("unchecked")
  private static List<UnitTestRealWrites.RealWrite> realWrites(
      IPipelineEngine<PipelineMeta> pipeline) {
    if (pipeline == null) {
      return List.of();
    }
    Object found = pipeline.getExtensionDataMap().get(DataSetConst.UNIT_TEST_REAL_WRITES);
    return found instanceof List<?> list
        ? List.copyOf((List<UnitTestRealWrites.RealWrite>) list)
        : List.of();
  }
}
