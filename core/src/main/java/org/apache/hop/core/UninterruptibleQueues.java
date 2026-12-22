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

package org.apache.hop.core;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Timed offer and poll for the blocking row sets that do not lose an interrupt. An interrupt of the
 * waiting thread does not end the wait early: the call waits once more for the same time and
 * restores the interrupt flag before it returns, so whoever interrupted the thread still sees it.
 * Only a second interrupt during that second wait gives up.
 */
final class UninterruptibleQueues {

  private UninterruptibleQueues() {}

  static <T> boolean offer(BlockingQueue<T> queue, T element, long timeout, TimeUnit unit) {
    try {
      return queue.offer(element, timeout, unit);
    } catch (InterruptedException e) {
      try {
        return queue.offer(element, timeout, unit);
      } catch (InterruptedException again) {
        return false;
      } finally {
        Thread.currentThread().interrupt();
      }
    }
  }

  static <T> T poll(BlockingQueue<T> queue, long timeout, TimeUnit unit) {
    try {
      return queue.poll(timeout, unit);
    } catch (InterruptedException e) {
      try {
        return queue.poll(timeout, unit);
      } catch (InterruptedException again) {
        return null;
      } finally {
        Thread.currentThread().interrupt();
      }
    }
  }
}
