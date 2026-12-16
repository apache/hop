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

package org.apache.hop.pipeline.transforms.mqtt.ssl;

import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.Provider;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import javax.net.ssl.KeyManager;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.bouncycastle.asn1.pkcs.PrivateKeyInfo;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.PEMEncryptedKeyPair;
import org.bouncycastle.openssl.PEMKeyPair;
import org.bouncycastle.openssl.PEMParser;
import org.bouncycastle.openssl.jcajce.JcaPEMKeyConverter;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8DecryptorProviderBuilder;
import org.bouncycastle.openssl.jcajce.JcePEMDecryptorProviderBuilder;
import org.bouncycastle.pkcs.PKCS8EncryptedPrivateKeyInfo;

/**
 * Builds the TLS socket factory for an {@code ssl://} or {@code wss://} broker from PEM files.
 *
 * <p>Every file is optional. Without a CA file the JVM's default trust store checks the broker's
 * certificate. The client certificate and its private key are only needed when the broker asks for
 * one, and then come as a pair. The key can be PKCS#1, PKCS#8 or SEC1 (EC), encrypted or not: the
 * key password decrypts an encrypted key.
 */
public final class MqttSslSocketFactory {
  private static final Class<?> PKG = MqttSslSocketFactory.class;

  /** Not registered as a JCA provider: only used here to read and decrypt keys. */
  private static final Provider BOUNCY_CASTLE = new BouncyCastleProvider();

  private MqttSslSocketFactory() {}

  /**
   * @param caFile the PEM file with the certificate(s) of the authority that signed the broker's
   *     certificate, or empty for the JVM's trust store
   * @param certFile the PEM file with the client certificate (chain), or empty
   * @param keyFile the PEM file with the client's private key, or empty
   * @param keyPassword the password of an encrypted private key, or empty
   * @return the socket factory to hand to the MQTT client
   * @throws HopException when a file can't be read or the certificate comes without its key
   */
  public static SSLSocketFactory create(
      String caFile, String certFile, String keyFile, String keyPassword) throws HopException {
    try {
      SSLContext context = SSLContext.getInstance("TLS");
      context.init(keyManagers(certFile, keyFile, keyPassword), trustManagers(caFile), null);
      return context.getSocketFactory();
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          BaseMessages.getString(PKG, "MqttSslSocketFactory.Error.CreateContext"), e);
    }
  }

  private static TrustManager[] trustManagers(String caFile) throws Exception {
    if (Utils.isEmpty(caFile)) {
      return null;
    }
    KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
    trustStore.load(null, null);
    int index = 0;
    for (Certificate certificate : readCertificates(caFile)) {
      trustStore.setCertificateEntry("ca-" + index++, certificate);
    }
    TrustManagerFactory factory =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    factory.init(trustStore);
    return factory.getTrustManagers();
  }

  private static KeyManager[] keyManagers(String certFile, String keyFile, String keyPassword)
      throws Exception {
    boolean hasCert = !Utils.isEmpty(certFile);
    boolean hasKey = !Utils.isEmpty(keyFile);
    if (!hasCert && !hasKey) {
      return null;
    }
    if (!hasCert || !hasKey) {
      throw new HopException(
          BaseMessages.getString(PKG, "MqttSslSocketFactory.Error.CertificateWithoutKey"));
    }
    List<Certificate> chain = readCertificates(certFile);
    PrivateKey privateKey = readPrivateKey(keyFile, keyPassword);

    // The key store only lives in memory: any password protects the entry.
    char[] entryPassword = Utils.isEmpty(keyPassword) ? new char[0] : keyPassword.toCharArray();
    KeyStore keyStore = KeyStore.getInstance(KeyStore.getDefaultType());
    keyStore.load(null, null);
    keyStore.setKeyEntry("client", privateKey, entryPassword, chain.toArray(new Certificate[0]));
    KeyManagerFactory factory =
        KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
    factory.init(keyStore, entryPassword);
    return factory.getKeyManagers();
  }

  static List<Certificate> readCertificates(String filename) throws Exception {
    try (InputStream inputStream = HopVfs.getInputStream(filename)) {
      Collection<? extends Certificate> certificates =
          CertificateFactory.getInstance("X.509").generateCertificates(inputStream);
      if (certificates.isEmpty()) {
        throw new HopException(
            BaseMessages.getString(PKG, "MqttSslSocketFactory.Error.NoCertificate", filename));
      }
      return new ArrayList<>(certificates);
    }
  }

  static PrivateKey readPrivateKey(String filename, String password) throws Exception {
    JcaPEMKeyConverter converter = new JcaPEMKeyConverter().setProvider(BOUNCY_CASTLE);
    try (Reader reader =
            new InputStreamReader(HopVfs.getInputStream(filename), StandardCharsets.US_ASCII);
        PEMParser parser = new PEMParser(reader)) {
      Object object;
      while ((object = parser.readObject()) != null) {
        // Only the private part: an EC key may come without its (optional) public key.
        if (object instanceof PEMKeyPair keyPair) {
          return converter.getPrivateKey(keyPair.getPrivateKeyInfo());
        }
        if (object instanceof PrivateKeyInfo keyInfo) {
          return converter.getPrivateKey(keyInfo);
        }
        if (object instanceof PEMEncryptedKeyPair encryptedKeyPair) {
          return converter.getPrivateKey(
              encryptedKeyPair
                  .decryptKeyPair(
                      new JcePEMDecryptorProviderBuilder()
                          .setProvider(BOUNCY_CASTLE)
                          .build(passwordOf(filename, password)))
                  .getPrivateKeyInfo());
        }
        if (object instanceof PKCS8EncryptedPrivateKeyInfo encryptedKeyInfo) {
          return converter.getPrivateKey(
              encryptedKeyInfo.decryptPrivateKeyInfo(
                  new JceOpenSSLPKCS8DecryptorProviderBuilder()
                      .setProvider(BOUNCY_CASTLE)
                      .build(passwordOf(filename, password))));
        }
        // Anything else (parameters, a certificate next to the key): keep looking.
      }
    }
    throw new HopException(
        BaseMessages.getString(PKG, "MqttSslSocketFactory.Error.NoKey", filename));
  }

  private static char[] passwordOf(String filename, String password) throws HopException {
    if (Utils.isEmpty(password)) {
      throw new HopException(
          BaseMessages.getString(
              PKG, "MqttSslSocketFactory.Error.EncryptedKeyNoPassword", filename));
    }
    return password.toCharArray();
  }
}
