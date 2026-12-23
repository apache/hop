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

package org.apache.hop.mail.pipeline.transforms.mailinput;

import jakarta.mail.Folder;
import jakarta.mail.Message;
import jakarta.mail.MessagingException;
import java.util.Iterator;
import java.util.NoSuchElementException;

public class BatchFolderIterator implements Iterator<Message> {

  private static final int SIZE_ERR = -1;

  private final int start;
  private final int end;

  private final int batchSize;

  private int batchFirst;
  private int batchLast;

  private final Folder folder;

  private Message[] messages;
  private int buffIndex;

  private int msgCount;

  public BatchFolderIterator(Folder folder, int batchSize) {
    this(folder, batchSize, null, null);
  }

  public BatchFolderIterator(Folder folder, Integer batchSize, Integer start, Integer end) {
    this.folder = folder;
    try {
      this.msgCount = folder.getMessageCount();
    } catch (MessagingException e) {
      this.msgCount = SIZE_ERR;
    }
    this.batchSize = (batchSize == null) ? msgCount : batchSize;

    this.start = (start == null) ? 1 : start;
    this.end = (end == null) ? msgCount : end;

    this.batchFirst = this.start;
    this.batchLast = this.start - 1;

    messages = new Message[0];
  }

  public Message getMessage() {
    return null;
  }

  // TODO:search
  @Override
  public boolean hasNext() {
    return buffIndex < Math.min(messages.length, end) || getNextBatch();
  }

  private boolean getNextBatch() {
    if (batchLast >= end) {
      return false;
    } else {
      batchFirst = batchLast + 1;
      batchLast = Math.min(batchFirst + batchSize - 1, end);
      if (batchLast < batchFirst) {
        return false;
      }
      try {
        messages = folder.getMessages(batchFirst, batchLast);
        buffIndex = 0;
        return messages != null && messages.length > 0;
      } catch (MessagingException e) {
        return false;
      }
    }
  }

  @Override
  public Message next() {
    if (!hasNext()) {
      throw new NoSuchElementException();
    }
    return messages[buffIndex++];
  }

  /**
   * Not implemented.
   *
   * @throws UnsupportedOperationException
   */
  @Override
  public void remove() {
    throw new UnsupportedOperationException();
  }

  public String getFolderName() {
    return folder != null ? folder.getName() : null;
  }
}
