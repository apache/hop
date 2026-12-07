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

package org.apache.hop.pipeline.transforms.ldapinput;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import javax.naming.NamingEnumeration;
import javax.naming.directory.Attributes;
import javax.naming.directory.BasicAttributes;
import javax.naming.directory.SearchControls;
import javax.naming.directory.SearchResult;
import javax.naming.ldap.Control;
import javax.naming.ldap.InitialLdapContext;
import javax.naming.ldap.PagedResultsResponseControl;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.variables.Variables;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Reading the entries of a paged search, page after page, until a page comes back empty. */
class LdapConnectionPagingTest {

  private InitialLdapContext context;
  private LdapConnection connection;

  @BeforeEach
  void setUp() throws Exception {
    context = LdapMockProtocol.setup();
    LdapInputMeta meta = mock(LdapInputMeta.class);
    when(meta.getProtocol()).thenReturn(LdapMockProtocol.getName());
    when(meta.getHost()).thenReturn("host.mock");
    when(meta.getDerefAliases()).thenReturn("never");
    when(meta.getReferrals()).thenReturn("ignore");
    connection = new LdapConnection(mock(ILogChannel.class), new Variables(), meta, null);
    connection.setPagingSize(1);
  }

  @AfterEach
  void tearDown() {
    LdapMockProtocol.cleanup();
  }

  @Test
  void readsEveryPageAndStopsAtTheLastOne() throws Exception {
    when(context.search(anyString(), anyString(), any(SearchControls.class)))
        .thenReturn(page("cn=first"), page("cn=second"));
    Control[] morePages = cookie(new byte[] {1});
    Control[] lastPage = cookie(new byte[0]);
    when(context.getResponseControls()).thenReturn(morePages, lastPage);

    connection.search(
        "dc=hop", "(objectClass=*)", 0, null, LdapConnection.SEARCH_SCOPE_SUBTREE_SCOPE);

    assertEquals("cn=first", connection.getAttributes().get("dn").get());
    assertEquals("cn=second", connection.getAttributes().get("dn").get());
    assertNull(connection.getAttributes(), "the server returned no cookie: no more pages");
  }

  @Test
  void anEmptyNextPageEndsTheSearch() throws Exception {
    when(context.search(anyString(), anyString(), any(SearchControls.class)))
        .thenReturn(page("cn=first"), page());
    Control[] morePages = cookie(new byte[] {1});
    when(context.getResponseControls()).thenReturn(morePages);

    connection.search(
        "dc=hop", "(objectClass=*)", 0, null, LdapConnection.SEARCH_SCOPE_SUBTREE_SCOPE);

    Attributes first = connection.getAttributes();
    assertEquals("cn=first", first.get("dn").get());
    assertNull(connection.getAttributes(), "a page without entries ends the search");
  }

  private static Control[] cookie(byte[] cookie) {
    PagedResultsResponseControl control = mock(PagedResultsResponseControl.class);
    when(control.getCookie()).thenReturn(cookie);
    return new Control[] {control};
  }

  private static NamingEnumeration<SearchResult> page(String... dns) {
    List<SearchResult> results =
        Arrays.stream(dns)
            .map(
                dn -> {
                  SearchResult result = new SearchResult(dn, null, new BasicAttributes("cn", dn));
                  result.setNameInNamespace(dn);
                  return result;
                })
            .toList();
    Iterator<SearchResult> iterator = results.iterator();
    return new NamingEnumeration<>() {
      @Override
      public SearchResult next() {
        return iterator.next();
      }

      @Override
      public boolean hasMore() {
        return iterator.hasNext();
      }

      @Override
      public void close() {
        // Nothing to release
      }

      @Override
      public boolean hasMoreElements() {
        return iterator.hasNext();
      }

      @Override
      public SearchResult nextElement() {
        return iterator.next();
      }
    };
  }
}
