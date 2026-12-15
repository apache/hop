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

package org.apache.hop.pipeline.transforms.fileinput.text;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.compress.CompressionInputStream;
import org.apache.hop.core.compress.CompressionProviderFactory;
import org.apache.hop.core.compress.ICompressionProvider;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.file.EncodingType;
import org.apache.hop.core.io.CountingInputStream;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.pipeline.transform.BaseTransform;
import org.apache.hop.pipeline.transform.errorhandling.AbstractFileErrorHandler;
import org.apache.hop.pipeline.transforms.file.IBaseFileInputReader;
import org.apache.hop.pipeline.transforms.file.IBaseFileInputTransformControl;
import org.apache.hop.ui.pipeline.transform.common.TextFileLineScanner;

/** Reader for one text file. */
public class TextFileInputReader implements IBaseFileInputReader {
  private static final int BUFFER_SIZE_INPUT_STREAM = 8192;

  private final IBaseFileInputTransformControl transform;
  private final TextFileInputMeta meta;
  private final TextFileInputData data;
  private final ILogChannel log;

  private final CompressionInputStream in;

  private final CountingInputStream countingInputStream;

  /** Reads the lines from a buffer of decoded characters. */
  private final TextFileLineScanner lineScanner;

  protected long lineInFile;

  private boolean first;

  protected long lineNumberInFile;

  private long lastReportedVolumeIn;

  /** Skip the header lines: the file has them and this read starts at the top of the file. */
  private final boolean skipHeader;

  public TextFileInputReader(
      IBaseFileInputTransformControl transform,
      TextFileInputMeta meta,
      TextFileInputData data,
      FileObject file,
      ILogChannel log)
      throws Exception {
    this.transform = transform;
    this.meta = meta;
    this.data = data;
    this.log = log;

    ICompressionProvider provider =
        CompressionProviderFactory.getInstance()
            .getCompressionProviderByName(meta.getContent().getFileCompression());

    if (log.isDetailed()) {
      log.logDetailed(
          "This is a compressed file being handled by the " + provider.getName() + " provider");
    }

    // Running in parallel, a chunk of a large file is read up to its own lines only
    TextFileChunk chunk = data.parallel ? data.chunk : null;
    boolean ranged = chunk != null && !chunk.wholeFile();
    skipHeader = meta.getContent().isHeader() && (!ranged || chunk.startsFile());

    countingInputStream =
        new CountingInputStream(
            ranged
                ? TextFileChunkPlan.open(chunk, data.readAhead)
                : data.readAhead.openWholeFile(file));
    in = provider.createInputStream(countingInputStream);

    in.nextEntry();

    BufferedInputStream inStream = new BufferedInputStream(in, BUFFER_SIZE_INPUT_STREAM);

    InputStreamReader isr;
    if (ranged && !chunk.startsFile()) {
      // No byte order mark in the middle of a file: use the encoding found at its start
      isr = new InputStreamReader(inStream, chunk.charset());
    } else {
      isr = openReader(inStream);
    }

    String encoding = isr.getEncoding();
    data.encodingType = EncodingType.guessEncodingType(encoding);

    // Reading one character at a time from the InputStreamReader itself decodes every character
    // on its own, under the decoder's lock: scan a buffer of characters instead
    lineScanner = new TextFileLineScanner(isr);

    readInitial();
  }

  private InputStreamReader openReader(BufferedInputStream inStream) throws IOException {
    BOMDetector bom = new BOMDetector(inStream);
    if (bom.bomExist()) {
      // if BOM exist, use it instead defined charset
      return new InputStreamReader(inStream, bom.getCharset());
    } else if (!Utils.isEmpty(meta.getEncoding())) {
      return new InputStreamReader(inStream, meta.getEncoding());
    } else {
      return new InputStreamReader(inStream);
    }
  }

  protected void readInitial() throws Exception {
    data.doneWithHeader = !skipHeader;
    // /////////////////////////////////////////////////////////////////////////////
    // Read the first lines...

    /*
     * Keep track of the status of the file: are there any lines left to read?
     */
    data.doneReading = false;

    /*
     * OK, read a number of lines in the buffer: The header rows The nr rows in the page : optional The footer rows
     */
    int bufferSize = 1;
    bufferSize += skipHeader ? meta.getContent().getNrHeaderLines() : 0;
    bufferSize +=
        meta.getContent().isLayoutPaged()
            ? meta.getContent().getNrLinesPerPage()
                * (Math.max(0, meta.getContent().getNrWraps()) + 1)
            : Math.max(
                0,
                meta.getContent().getNrWraps()); // it helps when we have wrapped input w/o header

    bufferSize += meta.getContent().isFooter() ? meta.getContent().getNrFooterLines() : 0;

    // See if we need to skip the document header lines...
    if (meta.getContent().isLayoutPaged()) {
      for (int i = 0; i < meta.getContent().getNrLinesDocHeader(); i++) {
        // Just skip these...
        lineScanner.getLine(
            data.encodingType,
            data.fileFormatType,
            data.lineStringBuilder,
            data.enclosure,
            data.escapeCharacter,
            meta.isBreakInEnclosureAllowed()); // header
        // and
        // footer: not
        // wrapped
        lineNumberInFile++;
      }
    }

    for (int i = 0; i < bufferSize && !data.doneReading; i++) {
      boolean wasNotFiltered =
          tryToReadLine(!skipHeader || i >= meta.getContent().getNrHeaderLines());
      if (!wasNotFiltered) {
        // grab another line, this one got filtered
        bufferSize++;
      }
    }

    // Reset counters etc.
    data.headerLinesRead = 0;
    data.footerLinesRead = 0;
    data.pageLinesRead = 0;
  }

  @Override
  public boolean readRow() throws HopException {
    Object[] r = null;
    boolean retval = true;
    boolean putrow = false;

    if (!data.doneReading) {
      int repeats = 1;
      if (meta.getContent().isLineWrapped()) {
        repeats = meta.getContent().getNrWraps() > 0 ? meta.getContent().getNrWraps() : repeats;
      }

      if (!data.doneWithHeader && data.headerLinesRead == 0) {
        // We are just starting to read header lines, read them all
        repeats += meta.getContent().getNrHeaderLines() + 1;
      }

      // Read a number of lines...
      for (int i = 0; i < repeats && !data.doneReading; i++) {
        if (!tryToReadLine(true)) {
          repeats++;
        }
      }
    }

    if (data.lineBuffer.isEmpty()) {
      return false;
    }

    /*
     * Take the first line available in the buffer & remove the line from the buffer
     */
    TextFileLine textLine = data.lineBuffer.get(0);
    transform.incrementLinesInput();

    data.lineBuffer.remove(0);

    if (meta.getContent().isLayoutPaged()) {
      /*
       * Different rules apply: on each page: a header a number of data lines a footer
       */
      if (!data.doneWithHeader && data.pageLinesRead == 0) { // We are reading header lines
        if (log.isRowLevel()) {
          log.logRowlevel("P-HEADER (" + data.headerLinesRead + ") : " + textLine.line);
        }
        data.headerLinesRead++;
        if (data.headerLinesRead >= meta.getContent().getNrHeaderLines()) {
          data.doneWithHeader = true;
        }
      } else {
        // data lines or footer on a page

        if (data.pageLinesRead < meta.getContent().getNrLinesPerPage()) {
          // See if we are dealing with wrapped lines:
          if (meta.getContent().isLineWrapped()) {
            for (int i = 0; i < meta.getContent().getNrWraps(); i++) {
              String extra = "";
              if (!data.lineBuffer.isEmpty()) {
                extra = data.lineBuffer.get(0).line;
                data.lineBuffer.remove(0);
              }
              textLine.line += extra;
            }
          }

          if (log.isRowLevel()) {
            log.logRowlevel("P-DATA: " + textLine.line);
          }
          // Read a normal line on a page of data.
          data.pageLinesRead++;
          lineInFile++;
          long useNumber =
              meta.getContent().isRowNumberByFile() ? lineInFile : transform.getLinesWritten() + 1;
          r =
              TextFileInputUtils.convertLineToRow(
                  log,
                  textLine,
                  meta,
                  data.currentPassThruFieldsRow,
                  data.nrPassThruFields,
                  data.outputRowMeta,
                  data.convertRowMeta,
                  data.filename,
                  useNumber,
                  data.separator,
                  data.enclosure,
                  data.escapeCharacter,
                  data.dataErrorLineHandler,
                  meta.getAdditionalOutputFields(),
                  data.shortFilename,
                  data.path,
                  data.hidden,
                  data.lastModificationDateTime,
                  data.uriName,
                  data.rootUriName,
                  data.extension,
                  data.size);
          if (r != null) {
            putrow = true;
          }

          // Possible fix for paged layout header and line count off by 1
          // We need to reset these BEFORE the next header line is read, so that it
          // is treated as a header ... obviously, only if there is no footer, and we are
          // done reading data.
          if (!meta.getContent().isFooter()
              && (data.pageLinesRead == meta.getContent().getNrLinesPerPage())) {
            /*
             * OK, we are done reading the footer lines, start again on 'next page' with the header
             */
            data.doneWithHeader = false;
            data.headerLinesRead = 0;
            data.pageLinesRead = 0;
            data.footerLinesRead = 0;
            if (log.isRowLevel()) {
              log.logRowlevel("RESTART PAGE");
            }
          }
        } else {
          // done reading the data lines, skip the footer lines

          if (meta.getContent().isFooter()
              && data.footerLinesRead < meta.getContent().getNrFooterLines()) {
            if (log.isRowLevel()) {
              log.logRowlevel("P-FOOTER: " + textLine.line);
            }
            data.footerLinesRead++;
          }

          if (!meta.getContent().isFooter()
              || data.footerLinesRead >= meta.getContent().getNrFooterLines()) {
            /*
             * OK, we are done reading the footer lines, start again on 'next page' with the header
             */
            data.doneWithHeader = false;
            data.headerLinesRead = 0;
            data.pageLinesRead = 0;
            data.footerLinesRead = 0;
            if (log.isRowLevel()) {
              log.logRowlevel("RESTART PAGE");
            }
          }
        }
      }
    } else {
      // A normal data line, can also be a header or a footer line

      if (!data.doneWithHeader) { // We are reading header lines

        data.headerLinesRead++;
        if (data.headerLinesRead >= meta.getContent().getNrHeaderLines()) {
          data.doneWithHeader = true;
        }
      } else {
        /*
         * IF we are done reading and we have a footer AND the number of lines in the buffer is smaller then the number
         * of footer lines THEN we can remove the remaining rows from the buffer: they are all footer rows.
         */
        if (data.doneReading
            && meta.getContent().isFooter()
            && data.lineBuffer.size() < meta.getContent().getNrFooterLines()) {
          data.lineBuffer.clear();
        } else {
          // Not yet a footer line: it's a normal data line.

          // See if we are dealing with wrapped lines:
          if (meta.getContent().isLineWrapped()) {
            for (int i = 0; i < meta.getContent().getNrWraps(); i++) {
              String extra = "";
              if (!data.lineBuffer.isEmpty()) {
                extra = data.lineBuffer.get(0).line;
                data.lineBuffer.remove(0);
              } else {
                tryToReadLine(true);
                if (!data.lineBuffer.isEmpty()) {
                  extra = data.lineBuffer.remove(0).line;
                }
              }
              textLine.line += extra;
            }
          }
          if (data.filePlayList.isProcessingNeeded(
              textLine.file, textLine.lineNumber, AbstractFileErrorHandler.NO_PARTS)) {
            lineInFile++;
            long useNumber =
                meta.getContent().isRowNumberByFile()
                    ? lineInFile
                    : transform.getLinesWritten() + 1;
            r =
                TextFileInputUtils.convertLineToRow(
                    log,
                    textLine,
                    meta,
                    data.currentPassThruFieldsRow,
                    data.nrPassThruFields,
                    data.outputRowMeta,
                    data.convertRowMeta,
                    data.filename,
                    useNumber,
                    data.separator,
                    data.enclosure,
                    data.escapeCharacter,
                    data.dataErrorLineHandler,
                    meta.getAdditionalOutputFields(),
                    data.shortFilename,
                    data.path,
                    data.hidden,
                    data.lastModificationDateTime,
                    data.uriName,
                    data.rootUriName,
                    data.extension,
                    data.size);
            if (r != null) {
              if (log.isRowLevel()) {
                log.logRowlevel("Found data row: " + data.outputRowMeta.getString(r));
              }
              putrow = true;
            }
          } else {
            putrow = false;
          }
        }
      }
    }

    if (putrow && r != null) {
      // See if the previous values need to be repeated!
      if (data.nr_repeats > 0) {
        if (data.previousRow == null) { // First invocation...

          data.previousRow = data.outputRowMeta.cloneRow(r);
        } else {
          for (int i = 0; i < meta.getInputFields().size(); i++) {
            if (meta.getInputFields().get(i).isRepeated()) {
              if (r[i] == null) {
                // if it is empty: take the previous value!

                r[i] = data.previousRow[i];
              } else {
                // not empty: change the previous_row entry!

                data.previousRow[i] = r[i];
              }
            }
          }
        }
      }

      if (log.isRowLevel()) {
        log.logRowlevel("Putting row: " + data.outputRowMeta.getString(r));
      }
      transform.putRow(data.outputRowMeta, r);

      if (transform.getLinesInput() >= meta.getContent().getRowLimit()
          && meta.getContent().getRowLimit() > 0) {
        close();
        return false;
      }
    }

    if (transform.checkFeedback(transform.getLinesInput()) && log.isBasic()) {
      log.logBasic("linenr " + transform.getLinesInput());
    }

    reportDataVolumeIn();

    return retval;
  }

  private void reportDataVolumeIn() {
    long currentCount = countingInputStream.getCount();
    long delta = currentCount - lastReportedVolumeIn;
    if (delta > 0) {
      transform.addDataVolumeIn(delta);
      lastReportedVolumeIn = currentCount;
    }
  }

  @Override
  public void close() {
    try {
      // Close previous file!
      if (data.filename != null) {
        // Clear any remaining rows that have already been read
        data.lineBuffer.clear();

        // Increment the lines updated to reflect another file has been finished.
        // This allows us to give a state of progress in the run time metrics
        transform.incrementLinesUpdated();
        if (in != null) {
          reportDataVolumeIn();
          BaseTransform.closeQuietly(in);
        }
        lineScanner.close();
        data.filename = null; // send it down the next time.
        // Running in parallel, the copies share the file object: the transform closes it after its
        // last chunk (see TextFileChunkPlan.finish)
        if (data.file != null) {
          if (!data.parallel) {
            try {
              data.file.close();
            } catch (Exception e) {
              log.logError("Error closing file", e);
            }
          }
          data.file = null;
        }
      }
      data.dataErrorLineHandler.close();
    } catch (Exception e) {
      String errorMsg =
          "Couldn't close file : " + data.file.getName().getFriendlyURI() + " --> " + e.toString();
      log.logError(errorMsg);
      if (transform.failAfterBadFile(
          errorMsg,
          meta.getErrorHandling().isErrorIgnored(),
          meta.getErrorHandling().isSkipBadFiles())) {
        transform.stopAll();
      }
      transform.setErrors(transform.getErrors() + 1);
    }
  }

  protected boolean tryToReadLine(boolean applyFilter) throws HopFileException {
    String line;
    line =
        lineScanner.getLine(
            data.encodingType,
            data.fileFormatType,
            data.lineStringBuilder,
            data.enclosure,
            data.escapeCharacter,
            meta.isBreakInEnclosureAllowed());
    if (line != null) {
      // when there is no header, check the filter for the first line
      if (applyFilter) {
        // Filter row?
        boolean isFilterLastLine = false;
        boolean filterOK = checkFilterRow(line, isFilterLastLine);
        if (filterOK) {
          data.lineBuffer.add(
              new TextFileLine(line, lineNumberInFile++, data.file)); // Store it in the
          // line buffer...
        } else {
          return false;
        }
      } else { // don't checkFilterRow

        if (!meta.getContent().isNoEmptyLines() || !line.isEmpty()) {
          data.lineBuffer.add(
              new TextFileLine(line, lineNumberInFile++, data.file)); // Store it in the line
          // buffer...
        }
      }
    } else {
      data.doneReading = true;
    }
    return true;
  }

  /**
   * Check if the line should be taken.
   *
   * @param line
   * @param isFilterLastLine (dummy input param, only set when return value is false)
   * @return true when the line should be taken (when false, isFilterLastLine will be set)
   */
  private boolean checkFilterRow(String line, boolean isFilterLastLine) {
    boolean filterOK = true;

    // check for noEmptyLines
    if (meta.getContent().isNoEmptyLines() && line.isEmpty()) {
      filterOK = false;
    } else {
      // check the filters
      filterOK = data.filterProcessor.doFilters(line);
      if (!filterOK && data.filterProcessor.isStopProcessing()) {
        data.doneReading = true;
      }
    }

    return filterOK;
  }
}
