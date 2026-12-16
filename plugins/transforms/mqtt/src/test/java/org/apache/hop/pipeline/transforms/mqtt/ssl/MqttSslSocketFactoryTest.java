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

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.StringWriter;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.cert.X509Certificate;
import java.util.Date;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.bouncycastle.asn1.x500.X500Name;
import org.bouncycastle.cert.jcajce.JcaX509CertificateConverter;
import org.bouncycastle.cert.jcajce.JcaX509v3CertificateBuilder;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.openssl.PKCS8Generator;
import org.bouncycastle.openssl.jcajce.JcaPEMWriter;
import org.bouncycastle.openssl.jcajce.JcaPKCS8Generator;
import org.bouncycastle.openssl.jcajce.JceOpenSSLPKCS8EncryptorBuilder;
import org.bouncycastle.openssl.jcajce.JcePEMEncryptorBuilder;
import org.bouncycastle.operator.jcajce.JcaContentSignerBuilder;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Keys and certificates are made here, so no key material is checked in for this test. */
class MqttSslSocketFactoryTest {

  private static final String PASSWORD = "key-secret";

  private static final BouncyCastleProvider BC = new BouncyCastleProvider();

  private static KeyPair rsa;
  private static KeyPair ec;
  private static X509Certificate certificate;

  @TempDir Path folder;

  @BeforeAll
  static void setUpBeforeClass() throws Exception {
    HopClientEnvironment.init();
    KeyPairGenerator rsaGenerator = KeyPairGenerator.getInstance("RSA");
    rsaGenerator.initialize(2048);
    rsa = rsaGenerator.generateKeyPair();
    KeyPairGenerator ecGenerator = KeyPairGenerator.getInstance("EC", BC);
    ecGenerator.initialize(256);
    ec = ecGenerator.generateKeyPair();

    X500Name name = new X500Name("CN=hop-mqtt-test");
    long now = System.currentTimeMillis();
    certificate =
        new JcaX509CertificateConverter()
            .getCertificate(
                new JcaX509v3CertificateBuilder(
                        name,
                        BigInteger.ONE,
                        new Date(now - 60_000),
                        new Date(now + 3_600_000),
                        name,
                        rsa.getPublic())
                    .build(new JcaContentSignerBuilder("SHA256withRSA").build(rsa.getPrivate())));
  }

  @Test
  void readsPkcs1Pkcs8AndEcKeys() throws Exception {
    // JcaPEMWriter writes a bare key the OpenSSL way: BEGIN RSA PRIVATE KEY (PKCS#1).
    String pkcs1 = write("pkcs1.key", pem(rsa.getPrivate()));
    assertTrue(Files.readString(folder.resolve("pkcs1.key")).contains("BEGIN RSA PRIVATE KEY"));
    assertSameKey(rsa, MqttSslSocketFactory.readPrivateKey(pkcs1, null), "SHA256withRSA");

    String pkcs8 = write("pkcs8.key", pem(new JcaPKCS8Generator(rsa.getPrivate(), null)));
    assertSameKey(rsa, MqttSslSocketFactory.readPrivateKey(pkcs8, ""), "SHA256withRSA");

    String sec1 = write("ec.key", pem(ec.getPrivate()));
    assertTrue(Files.readString(folder.resolve("ec.key")).contains("BEGIN EC PRIVATE KEY"));
    assertSameKey(ec, MqttSslSocketFactory.readPrivateKey(sec1, null), "SHA256withECDSA");
  }

  @Test
  void decryptsEncryptedKeysWithThePassword() throws Exception {
    String pkcs8 =
        write(
            "encrypted-pkcs8.key",
            pem(
                new JcaPKCS8Generator(
                    rsa.getPrivate(),
                    new JceOpenSSLPKCS8EncryptorBuilder(PKCS8Generator.AES_256_CBC)
                        .setProvider(BC)
                        .setPassword(PASSWORD.toCharArray())
                        .build())));
    assertSameKey(rsa, MqttSslSocketFactory.readPrivateKey(pkcs8, PASSWORD), "SHA256withRSA");

    StringWriter legacy = new StringWriter();
    try (JcaPEMWriter writer = new JcaPEMWriter(legacy)) {
      writer.writeObject(
          rsa.getPrivate(),
          new JcePEMEncryptorBuilder("AES-128-CBC").setProvider(BC).build(PASSWORD.toCharArray()));
    }
    String openssl = write("encrypted-openssl.key", legacy.toString());
    assertSameKey(rsa, MqttSslSocketFactory.readPrivateKey(openssl, PASSWORD), "SHA256withRSA");

    assertThrows(HopException.class, () -> MqttSslSocketFactory.readPrivateKey(pkcs8, ""));
  }

  @Test
  void refusesAFileWithoutKey() throws Exception {
    String certFile = write("client.crt", pem(certificate));
    assertThrows(HopException.class, () -> MqttSslSocketFactory.readPrivateKey(certFile, null));
  }

  @Test
  void buildsTheSocketFactory() throws Exception {
    String ca = write("ca.crt", pem(certificate));
    String cert = write("client.crt", pem(certificate));
    String key = write("client.key", pem(rsa.getPrivate()));

    assertNotNull(MqttSslSocketFactory.create(ca, null, null, null));
    assertNotNull(MqttSslSocketFactory.create(null, null, null, null));
    assertNotNull(MqttSslSocketFactory.create(ca, cert, key, null));
  }

  @Test
  void needsTheCertificateAndTheKeyTogether() throws Exception {
    String cert = write("client.crt", pem(certificate));
    String key = write("client.key", pem(rsa.getPrivate()));

    assertThrows(HopException.class, () -> MqttSslSocketFactory.create(null, cert, null, null));
    assertThrows(HopException.class, () -> MqttSslSocketFactory.create(null, null, key, null));
    assertThrows(
        HopException.class,
        () ->
            MqttSslSocketFactory.create(
                folder.resolve("missing.crt").toString(), null, null, null));
  }

  private static String pem(Object object) throws IOException {
    StringWriter text = new StringWriter();
    try (JcaPEMWriter writer = new JcaPEMWriter(text)) {
      writer.writeObject(object);
    }
    return text.toString();
  }

  private String write(String filename, String content) throws IOException {
    Path file = folder.resolve(filename);
    Files.writeString(file, content, StandardCharsets.US_ASCII);
    return file.toString();
  }

  /** The key read signs what the public key of the pair verifies. */
  private static void assertSameKey(KeyPair pair, PrivateKey key, String algorithm)
      throws Exception {
    byte[] data = "hop".getBytes(StandardCharsets.UTF_8);
    Signature signer = Signature.getInstance(algorithm, BC);
    signer.initSign(key);
    signer.update(data);
    byte[] signature = signer.sign();
    PublicKey publicKey = pair.getPublic();
    Signature verifier = Signature.getInstance(algorithm, BC);
    verifier.initVerify(publicKey);
    verifier.update(data);
    assertTrue(verifier.verify(signature));
  }
}
