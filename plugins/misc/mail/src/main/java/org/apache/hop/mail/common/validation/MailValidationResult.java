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

package org.apache.hop.mail.common.validation;

/**
 * The result of validating one email address.
 *
 * @param status valid, invalid or unknown
 * @param message why the address is not valid, or null when it is
 */
public record MailValidationResult(MailValidationStatus status, String message) {

  public static MailValidationResult valid() {
    return new MailValidationResult(MailValidationStatus.VALID, null);
  }

  public static MailValidationResult invalid(String message) {
    return new MailValidationResult(MailValidationStatus.INVALID, message);
  }

  public static MailValidationResult unknown(String message) {
    return new MailValidationResult(MailValidationStatus.UNKNOWN, message);
  }

  /**
   * @param unknownIsValid what to answer when the status is {@link MailValidationStatus#UNKNOWN}
   * @return true for a valid address
   */
  public boolean isValid(boolean unknownIsValid) {
    return switch (status) {
      case VALID -> true;
      case INVALID -> false;
      case UNKNOWN -> unknownIsValid;
    };
  }
}
