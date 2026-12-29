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

package org.apache.hop.marketplace.env;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.plugins.installspec.HopInstallSpec;
import org.apache.hop.core.plugins.installspec.HopInstallSpecFiles;
import org.apache.hop.core.plugins.installspec.HopInstallSpecLoader;
import org.apache.hop.marketplace.config.MarketplaceHttp;

/**
 * The install spec a command was pointed at with {@code -f}: a local file, or a file published at
 * an https address.
 *
 * <p>An install spec decides which plugins are installed, so it must not be readable by anyone who
 * can modify it in transit: plain http is refused. It is requested without credentials.
 */
public final class InstallSpecSource {

  private static final Pattern URL = Pattern.compile("^https?://.*", Pattern.CASE_INSENSITIVE);

  private static final Duration TIMEOUT = Duration.ofSeconds(60);

  /** The file, or null when the spec is at {@link #address}. */
  private final Path file;

  private final URI address;

  private InstallSpecSource(Path file, URI address) {
    this.file = file;
    this.address = address;
  }

  public static InstallSpecSource of(Path file) {
    return new InstallSpecSource(file.toAbsolutePath().normalize(), null);
  }

  public static InstallSpecSource of(String file) throws HopException {
    if (!isUrl(file)) {
      return of(Path.of(file));
    }
    URI address = parse(file.trim());
    if (!MarketplaceHttp.isHttps(file.trim())) {
      throw new HopException(
          "Install spec files can only be read over https, so that they cannot be modified in"
              + " transit. Download the file and pass its path if the host has no TLS: "
              + withoutSecrets(address));
    }
    return new InstallSpecSource(null, address);
  }

  public static boolean isUrl(String file) {
    return file != null && URL.matcher(file.trim()).matches();
  }

  /**
   * An address without a readable host is refused without repeating it: a password with a character
   * that is not encoded is what makes an address unreadable, and then nothing says where it ends.
   */
  private static URI parse(String url) throws HopException {
    try {
      URI address = new URI(url);
      if (address.getHost() != null) {
        return address;
      }
    } catch (URISyntaxException e) {
      // reported below: the message of this exception repeats the address
    }
    throw new HopException(
        "The address of the install spec file is not a valid URL. It is not shown here, because it"
            + " can contain a password.");
  }

  public HopInstallSpec load() throws HopException {
    if (address == null) {
      return HopInstallSpecLoader.load(file);
    }
    return download(address, MarketplaceHttp.newClient(), TIMEOUT);
  }

  static HopInstallSpec download(URI address, HttpClient client, Duration timeout)
      throws HopException {
    String shown = withoutSecrets(address);
    HttpResponse<byte[]> response = get(address, client, timeout);
    if (response.statusCode() != 200) {
      throw new HopException(
          "Unable to download install spec file "
              + shown
              + " (HTTP "
              + response.statusCode()
              + "). It is requested without credentials, so it has to be publicly readable");
    }
    HopInstallSpec spec =
        HopInstallSpecLoader.load(
            new ByteArrayInputStream(response.body()),
            HopInstallSpecFiles.baseName(address.getPath()),
            shown);
    // A server can answer 200 with an empty page, an error document or another kind of file. All of
    // those read as a spec without plugins, and applying that with --prune uninstalls everything.
    if (!asksForSomething(spec)) {
      throw new HopException(
          "No plugins or dependencies in install spec file " + shown + ". Is it an install spec?");
    }
    return spec;
  }

  /** Whether an entry names what to install; entries that do not are skipped by an apply. */
  private static boolean asksForSomething(HopInstallSpec spec) {
    boolean plugin =
        spec.getPlugins() != null
            && spec.getPlugins().stream()
                .anyMatch(ref -> ref != null && StringUtils.isNotBlank(ref.getArtifactId()));
    return plugin
        || (spec.getDependencies() != null
            && spec.getDependencies().stream()
                .anyMatch(
                    ref ->
                        ref != null
                            && StringUtils.isNoneBlank(
                                ref.getGroupId(), ref.getArtifactId(), ref.getVersion())));
  }

  /**
   * The whole response within {@code timeout}. The timeout of an {@link HttpRequest} ends when the
   * headers arrive, so on its own it does not stop a server that stalls while sending the file.
   */
  private static HttpResponse<byte[]> get(URI address, HttpClient client, Duration timeout)
      throws HopException {
    CompletableFuture<HttpResponse<byte[]>> response =
        client.sendAsync(
            HttpRequest.newBuilder(address).GET().build(), HttpResponse.BodyHandlers.ofByteArray());
    String reason;
    try {
      return response.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      reason = "interrupted";
    } catch (TimeoutException e) {
      reason = "no complete answer within " + timeout.toSeconds() + " seconds";
    } catch (ExecutionException e) {
      reason = String.valueOf(e.getCause());
    } finally {
      response.cancel(true);
    }
    // The reason is part of the message, not the cause: a refused connection has no message of its
    // own, and HopException then prints its whole stack trace.
    throw new HopException(
        "Unable to download install spec file " + withoutSecrets(address) + ": " + reason);
  }

  /** How to install what this file asks for, without repeating a token in the address. */
  public String applyHint() {
    String hint = "Run: hop marketplace apply -f " + this;
    if (address == null || StringUtils.isEmpty(address.getRawQuery())) {
      return hint;
    }
    return hint + "\nThe query string of the URL is left out here. Add it to the command.";
  }

  /** The address without its user info and query, either of which can hold a token. */
  private static String withoutSecrets(URI address) {
    return address.getScheme()
        + "://"
        + address.getHost()
        + (address.getPort() < 0 ? "" : ":" + address.getPort())
        + address.getRawPath();
  }

  @Override
  public String toString() {
    return address == null ? file.toString() : withoutSecrets(address);
  }
}
