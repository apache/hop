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

package org.apache.hop.ui.hopgui.notifications.providers;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.CloseableHttpResponse;
import org.apache.hc.core5.http.ClassicHttpRequest;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.notifications.INotificationProvider;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

/**
 * Every poll builds its own HTTP client. It has to be closed when the poll is over, whatever the
 * outcome, or each poll leaves a connection pool and its sockets behind.
 */
class NotificationClientClosedTest {

  private CloseableHttpClient client;
  private MockedStatic<NotificationHttp> http;

  @BeforeEach
  void setUp() {
    client = mock(CloseableHttpClient.class);
    http = mockStatic(NotificationHttp.class, Mockito.CALLS_REAL_METHODS);
    http.when(NotificationHttp::newClient).thenReturn(client);
    http.when(() -> NotificationHttp.newClient(any(), any(), any())).thenReturn(client);
  }

  @AfterEach
  void tearDown() {
    http.close();
  }

  @Test
  void aFeedPollClosesItsClient() throws Exception {
    answerNotModified();

    rss().fetchNotifications();

    verify(client).close();
  }

  @Test
  void aFailedFeedPollClosesItsClient() throws Exception {
    when(client.execute(any(ClassicHttpRequest.class))).thenThrow(new IOException("unreachable"));

    assertThrows(HopException.class, () -> rss().fetchNotifications());

    verify(client).close();
  }

  @Test
  void aReleasesPollClosesItsClient() throws Exception {
    answerNotModified();

    releases().fetchNotifications();

    verify(client).close();
  }

  @Test
  void aFailedReleasesPollClosesItsClient() throws Exception {
    when(client.execute(any(ClassicHttpRequest.class))).thenThrow(new IOException("unreachable"));

    assertThrows(HopException.class, () -> releases().fetchNotifications());

    verify(client).close();
  }

  private void answerNotModified() throws IOException {
    CloseableHttpResponse response = mock(CloseableHttpResponse.class);
    when(response.getCode()).thenReturn(304);
    when(client.execute(any(ClassicHttpRequest.class))).thenReturn(response);
  }

  private static INotificationProvider rss() {
    return new RssNotificationProvider(
        "https://example.com/feed.atom", "feed-source", "Example Feed");
  }

  private static INotificationProvider releases() {
    return new GitHubReleasesNotificationProvider("apache", "hop", "releases", "Hop releases");
  }
}
