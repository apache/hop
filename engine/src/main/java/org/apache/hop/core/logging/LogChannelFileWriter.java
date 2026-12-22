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

package org.apache.hop.core.logging;

import java.io.IOException;
import java.io.OutputStream;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.vfs.HopVfs;

/**
 * This class takes care of polling the central log store for new log messages belonging to a
 * certain log channel ID (and children). The log lines will be written to a logging file.
 */
public class LogChannelFileWriter {
  private String logChannelId;
  private FileObject logFile;
  private boolean appending;
  private int pollingInterval;

  private final AtomicBoolean active;
  private final AtomicBoolean finished;

  private HopException exception;
  protected OutputStream logFileOutputStream;

  private final LogChannelFileWriterBuffer buffer;

  /**
   * Create a new log channel file writer
   *
   * @param logChannelId The log channel (+children) to write to the log file
   * @param logFile The logging file to write to
   * @param appending set to true if you want to append to an existing file
   * @param pollingInterval The polling interval in milliseconds.
   * @throws HopException in case the specified log file can't be created.
   */
  public LogChannelFileWriter(
      String logChannelId, FileObject logFile, boolean appending, int pollingInterval)
      throws HopException {
    this.logChannelId = logChannelId;
    this.logFile = logFile;
    this.appending = appending;
    this.pollingInterval = pollingInterval;

    active = new AtomicBoolean(false);
    finished = new AtomicBoolean(false);

    try {
      logFileOutputStream = HopVfs.getOutputStream(logFile, appending);
    } catch (IOException e) {
      throw new HopException(
          "There was an error while trying to open file '" + logFile + "' for writing", e);
    }

    this.buffer = new LogChannelFileWriterBuffer(this.logChannelId);
    LoggingRegistry.getInstance().registerLogChannelFileWriterBuffer(this.buffer);
  }

  /**
   * Create a new log channel file writer
   *
   * @param logChannelId The log channel (+children) to write to the log file
   * @param logFile The logging file to write to
   * @param appending set to true if you want to append to an existing file
   * @throws HopException in case the specified log file can't be created.
   */
  public LogChannelFileWriter(String logChannelId, FileObject logFile, boolean appending)
      throws HopException {
    this(logChannelId, logFile, appending, 1000);
  }

  /**
   * Start the logging thread which will write log data from the specified log channel to the log
   * file. In case of an error, the exception will be available with method getException().
   */
  public void startLogging() {

    exception = null;
    active.set(true);

    // A platform thread on purpose: this one lives for the duration of the logging channel and is
    // referenced by callers to join on, a virtual thread buys us nothing here.
    @SuppressWarnings("java:S6881")
    Thread thread =
        new Thread(
            () -> {
              try {

                while (active.get() && exception == null) {
                  flush();
                  Thread.sleep(pollingInterval);
                }
                // When done, save the last bit as well...
                flush();

              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                exception =
                    new HopException("There was an error logging to file '" + logFile + "'", e);
              } catch (Exception e) {
                exception =
                    new HopException("There was an error logging to file '" + logFile + "'", e);
              } finally {
                try {
                  if (logFileOutputStream != null) {
                    logFileOutputStream.close();
                    logFileOutputStream = null;
                  }

                  if (buffer != null) {
                    LoggingRegistry.getInstance()
                        .removeLogChannelFileWriterBuffer(buffer.getLogChannelId());
                  }
                } catch (Exception e) {
                  exception =
                      new HopException(
                          "There was an error closing log file file '" + logFile + "'", e);
                } finally {
                  finished.set(true);
                }
              }
            });
    thread.start();
  }

  public synchronized void flush() {
    try {
      StringBuffer buffer = this.buffer.getBuffer();
      logFileOutputStream.write(buffer.toString().getBytes());
      logFileOutputStream.flush();

    } catch (Exception e) {
      exception = new HopException("There was an error logging to file '" + logFile + "'", e);
    }
  }

  public void stopLogging() {
    flush();
    active.set(false);
    while (!finished.get()) {
      Thread.yield();
    }

    if (this.buffer != null) {
      LoggingRegistry.getInstance().removeLogChannelFileWriterBuffer(this.buffer.getLogChannelId());
    }
  }

  public HopException getException() {
    return exception;
  }

  /**
   * @return the logChannelId
   */
  public String getLogChannelId() {
    return logChannelId;
  }

  /**
   * @param logChannelId the logChannelId to set
   */
  public void setLogChannelId(String logChannelId) {
    this.logChannelId = logChannelId;
  }

  /**
   * @return the logFile
   */
  public FileObject getLogFile() {
    return logFile;
  }

  /**
   * @param logFile the logFile to set
   */
  public void setLogFile(FileObject logFile) {
    this.logFile = logFile;
  }

  /**
   * @return the appending
   */
  public boolean isAppending() {
    return appending;
  }

  /**
   * @param appending the appending to set
   */
  public void setAppending(boolean appending) {
    this.appending = appending;
  }

  /**
   * @return the pollingInterval
   */
  public int getPollingInterval() {
    return pollingInterval;
  }

  /**
   * @param pollingInterval the pollingInterval to set
   */
  public void setPollingInterval(int pollingInterval) {
    this.pollingInterval = pollingInterval;
  }
}
