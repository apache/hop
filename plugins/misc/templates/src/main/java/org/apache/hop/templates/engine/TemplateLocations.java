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

package org.apache.hop.templates.engine;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Locale;
import java.util.Optional;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.http.HopHttp;
import org.apache.hop.core.http.HttpCredentials;
import org.apache.hop.core.http.IHttpAuthentication;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.templates.config.TemplateCatalogSource;

/**
 * Reads catalogs and archives from where a catalog points: an https URL, a local file or folder, or
 * an http URL on this machine.
 *
 * <p>Redirects are followed here rather than by the HTTP client, so that a catalog's credentials
 * are sent only to the catalog's own scheme, host and port, and never to a host a redirect or an
 * absolute archive URL points at.
 */
public final class TemplateLocations {

  /** The most bytes a catalog may have. */
  public static final long MAX_CATALOG_BYTES = 5L * 1024 * 1024;

  /** The most bytes an archive may have. */
  public static final long MAX_ARCHIVE_BYTES = 256L * 1024 * 1024;

  private static final int MAX_REDIRECTS = 5;
  private static final Duration TIMEOUT = Duration.ofMinutes(5);

  private TemplateLocations() {}

  /** True for an http or https URL; anything else is a local file or folder. */
  public static boolean isRemote(String location) {
    String lower = StringUtils.trimToEmpty(location).toLowerCase(Locale.ROOT);
    return lower.startsWith("https://") || lower.startsWith("http://");
  }

  /** Refuse a remote location Hop does not download from: only https, and http to this machine. */
  public static void checkAllowed(String location) throws HopException {
    if (!isRemote(location)) {
      return;
    }
    URI uri = toUri(location);
    if ("https".equalsIgnoreCase(uri.getScheme())) {
      return;
    }
    if (isLoopback(uri.getHost())) {
      return;
    }
    throw new HopException(
        "Templates are only downloaded over https (http only from this machine): " + location);
  }

  static boolean isLoopback(String host) {
    if (StringUtils.isBlank(host)) {
      return false;
    }
    if ("localhost".equalsIgnoreCase(host)) {
      return true;
    }
    String bare = host.startsWith("[") ? host.substring(1, host.length() - 1) : host;
    if (!bare.matches("[0-9.]+") && !bare.contains(":")) {
      // A name other than localhost would need a DNS lookup to tell, and DNS can lie.
      return false;
    }
    try {
      return InetAddress.getByName(bare).isLoopbackAddress();
    } catch (IOException e) {
      return false;
    }
  }

  /**
   * Resolve {@code reference} against the location of a catalog: a relative archive or descriptor
   * path is relative to the folder the catalog is in.
   */
  public static String resolve(String catalogLocation, String reference) throws HopException {
    if (StringUtils.isBlank(reference)) {
      throw new HopException("Empty reference in catalog " + catalogLocation);
    }
    if (isRemote(reference)) {
      return reference;
    }
    if (isRemote(catalogLocation)) {
      if (reference.contains(":")) {
        // A remote catalog does not point at files on this machine (file:, zip:, C:\...).
        throw new HopException(
            "Catalog "
                + catalogLocation
                + " refers to a location that is not on the web: "
                + reference);
      }
      return toUri(catalogLocation).resolve(reference).toString();
    }
    try {
      FileObject catalog = HopVfs.getFileObject(catalogLocation);
      FileObject folder = catalog.isFolder() ? catalog : catalog.getParent();
      return folder.resolveFile(reference).getName().getURI();
    } catch (Exception e) {
      throw new HopException("Unable to resolve '" + reference + "' in " + catalogLocation, e);
    }
  }

  /**
   * The catalog file a source points at: the location itself, or {@code catalog.yaml} in it when it
   * is a local folder.
   */
  public static String catalogFile(String location) throws HopException {
    if (isRemote(location)) {
      return location;
    }
    try {
      FileObject file = HopVfs.getFileObject(location);
      if (file.isFolder()) {
        return file.resolveFile("catalog.yaml").getName().getURI();
      }
      return file.getName().getURI();
    } catch (Exception e) {
      throw new HopException("Unable to find the catalog at " + location, e);
    }
  }

  /**
   * Read a whole file. A remote file gets the credentials of {@code source} when it is on the same
   * origin as {@code catalogLocation}, the resolved location of the source's catalog.
   */
  public static byte[] readBytes(
      String location, TemplateCatalogSource source, String catalogLocation, long maxBytes)
      throws HopException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    copy(location, source, catalogLocation, out, maxBytes);
    return out.toByteArray();
  }

  /** Download a file into {@code target}, as {@link #readBytes} reads one. */
  public static void download(
      String location,
      TemplateCatalogSource source,
      String catalogLocation,
      Path target,
      long maxBytes)
      throws HopException {
    try (OutputStream out = Files.newOutputStream(target)) {
      copy(location, source, catalogLocation, out, maxBytes);
    } catch (HopException e) {
      throw e;
    } catch (IOException e) {
      throw new HopException("Unable to write " + target, e);
    }
  }

  private static void copy(
      String location,
      TemplateCatalogSource source,
      String catalogLocation,
      OutputStream out,
      long maxBytes)
      throws HopException {
    if (!isRemote(location)) {
      try (InputStream in = HopVfs.getInputStream(location)) {
        limitedCopy(in, out, maxBytes, location);
        return;
      } catch (HopException e) {
        throw e;
      } catch (Exception e) {
        throw new HopException("Unable to read " + location, e);
      }
    }
    HttpClient client =
        HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();
    String current = location;
    for (int hop = 0; hop <= MAX_REDIRECTS; hop++) {
      checkAllowed(current);
      IHttpAuthentication authentication = credentialsFor(source, catalogLocation, current);
      HttpResponse<InputStream> response;
      try {
        response =
            HopHttp.send(
                client,
                current,
                null,
                null,
                TIMEOUT,
                authentication,
                HttpResponse.BodyHandlers.ofInputStream());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        throw new HopException("Interrupted while reading " + current, e);
      } catch (IOException | IllegalArgumentException e) {
        throw new HopException("Unable to read " + current + ": " + e.getMessage(), e);
      }
      int status = response.statusCode();
      try (InputStream body = response.body()) {
        if (status >= 300 && status < 400) {
          Optional<String> next = response.headers().firstValue("Location");
          if (next.isEmpty()) {
            throw new HopException("Redirect without a location from " + current);
          }
          current = toUri(current).resolve(next.get()).toString();
          if (!isRemote(current)) {
            throw new HopException("Refusing a redirect to " + current);
          }
          continue;
        }
        if (status < 200 || status >= 300) {
          throw new HopException(
              "Reading " + current + " failed with HTTP " + status + authHint(status, source));
        }
        limitedCopy(body, out, maxBytes, current);
        return;
      } catch (IOException e) {
        throw new HopException("Unable to read " + current, e);
      }
    }
    throw new HopException("Too many redirects from " + location);
  }

  /**
   * The source's credentials when {@code url} is on the origin of the catalog, otherwise none.
   * {@code catalogLocation} is resolved: a catalog URL with variables still gets its credentials.
   */
  static IHttpAuthentication credentialsFor(
      TemplateCatalogSource source, String catalogLocation, String url) {
    if (source == null || !HttpCredentials.sameOrigin(catalogLocation, url)) {
      return null;
    }
    return source.credentials();
  }

  private static String authHint(int status, TemplateCatalogSource source) {
    if (!HopHttp.isAuthFailure(status) || source == null) {
      return "";
    }
    String prefix =
        TemplateCatalogSource.VARIABLE_PREFIX
            + "_"
            + HttpCredentials.environmentIdPrefix(source.getId());
    if (!source.credentials().hasCredentials()) {
      return ". No credentials were sent. Set "
          + prefix
          + "_USERNAME and _PASSWORD, or "
          + prefix
          + "_TOKEN with auth type 'token' on the catalog";
    }
    return ". The credentials for catalog '"
        + source.getId()
        + "' were rejected; check them, or whether your access includes this template";
  }

  private static void limitedCopy(InputStream in, OutputStream out, long maxBytes, String what)
      throws IOException, HopException {
    byte[] buffer = new byte[64 * 1024];
    long total = 0;
    int read;
    while ((read = in.read(buffer)) >= 0) {
      total += read;
      if (total > maxBytes) {
        throw new HopException(what + " is larger than " + maxBytes + " bytes");
      }
      out.write(buffer, 0, read);
    }
  }

  private static URI toUri(String location) throws HopException {
    try {
      return new URI(location.trim());
    } catch (URISyntaxException e) {
      throw new HopException("Not a valid URL: " + location, e);
    }
  }
}
