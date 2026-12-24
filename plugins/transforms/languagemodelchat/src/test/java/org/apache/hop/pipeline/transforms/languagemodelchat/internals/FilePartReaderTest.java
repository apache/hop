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
package org.apache.hop.pipeline.transforms.languagemodelchat.internals;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.langchain4j.data.message.Content;
import dev.langchain4j.data.message.ImageContent;
import dev.langchain4j.data.message.PdfFileContent;
import dev.langchain4j.data.message.TextContent;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import org.apache.hop.core.HopEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.Variables;
import org.apache.hop.pipeline.transforms.languagemodelchat.FileUsage;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.FilePart;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.Kind;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.Part;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.TextPart;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FilePartReaderTest {

  /** A 1x1 transparent PNG. */
  private static final byte[] PNG =
      Base64.getDecoder()
          .decode(
              "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/q842iQAAAABJRU5ErkJggg==");

  @TempDir Path dir;

  @BeforeAll
  static void init() throws Exception {
    HopEnvironment.init();
  }

  private static LanguageModelChatMeta meta() {
    LanguageModelChatMeta meta = new LanguageModelChatMeta();
    meta.setDefault();
    return meta;
  }

  private static FilePartReader reader(LanguageModelChatMeta meta, FileContentCache cache)
      throws HopException {
    return new FilePartReader(meta, new Variables(), cache);
  }

  @Test
  void textFileBecomesTextContent() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "hello world");
    List<Content> contents =
        reader(meta(), new FileContentCache())
            .toContents(
                List.of(new TextPart("Summarize: "), new FilePart(Kind.FILE, doc.toString())));

    assertEquals(2, contents.size());
    assertEquals("Summarize: ", ((TextContent) contents.get(0)).text());
    assertEquals("hello world", ((TextContent) contents.get(1)).text());
  }

  @Test
  void blankTextPartsAndNullPathsAreSkipped() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "hello");
    List<Content> contents =
        reader(meta(), new FileContentCache())
            .toContents(
                List.of(
                    new TextPart("  "),
                    new FilePart(Kind.FILE, null),
                    new FilePart(Kind.FILE, doc.toString())));

    assertEquals(1, contents.size());
    assertEquals("hello", ((TextContent) contents.get(0)).text());
  }

  @Test
  void missingFileFails() throws Exception {
    FilePartReader reader = reader(meta(), new FileContentCache());
    List<Part> parts = List.of(new FilePart(Kind.FILE, dir.resolve("nope.txt").toString()));
    HopException e = assertThrows(HopException.class, () -> reader.toContents(parts));
    assertTrue(e.getMessage().contains("nope.txt"), e.getMessage());
  }

  @Test
  void sizeLimitFails() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "0123456789");
    LanguageModelChatMeta meta = meta();
    meta.setMaxFileSizeBytes("5");

    FilePartReader reader = reader(meta, new FileContentCache());
    List<Part> parts = List.of(new FilePart(Kind.FILE, doc.toString()));
    HopException e = assertThrows(HopException.class, () -> reader.toContents(parts));
    assertTrue(e.getMessage().contains("over the maximum of 5 bytes"), e.getMessage());
  }

  @Test
  void encodingIsApplied() throws Exception {
    Path doc = dir.resolve("latin.txt");
    Files.write(doc, "café".getBytes(StandardCharsets.ISO_8859_1));
    LanguageModelChatMeta meta = meta();
    meta.setFileEncoding("ISO-8859-1");

    List<Content> contents =
        reader(meta, new FileContentCache())
            .toContents(List.of(new FilePart(Kind.FILE, doc.toString())));

    assertEquals("café", ((TextContent) contents.get(0)).text());
  }

  @Test
  void invalidEncodingFails() {
    LanguageModelChatMeta meta = meta();
    meta.setFileEncoding("NOPE");
    assertThrows(HopException.class, () -> reader(meta, new FileContentCache()));
  }

  @Test
  void invalidMaxFileSizeFails() {
    LanguageModelChatMeta meta = meta();
    meta.setMaxFileSizeBytes("abc");
    assertThrows(HopException.class, () -> reader(meta, new FileContentCache()));
  }

  @Test
  void blankMaxFileSizeUsesTheDefault() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "hello");
    LanguageModelChatMeta meta = meta();
    meta.setMaxFileSizeBytes("");

    List<Content> contents =
        reader(meta, new FileContentCache())
            .toContents(List.of(new FilePart(Kind.FILE, doc.toString())));
    assertEquals("hello", ((TextContent) contents.get(0)).text());
  }

  @Test
  void imageBecomesBase64ImageContent() throws Exception {
    Path png = Files.write(dir.resolve("pixel.png"), PNG);

    List<Content> contents =
        reader(meta(), new FileContentCache())
            .toContents(List.of(new FilePart(Kind.IMAGE, png.toString())));

    assertEquals(1, contents.size());
    assertTrue(contents.get(0) instanceof ImageContent);
    ImageContent image = (ImageContent) contents.get(0);
    assertEquals("image/png", image.image().mimeType());
    assertEquals(Base64.getEncoder().encodeToString(PNG), image.image().base64Data());
  }

  @Test
  void unknownImageExtensionFails() throws Exception {
    Path pic = Files.write(dir.resolve("pic.xyz"), PNG);

    FilePartReader reader = reader(meta(), new FileContentCache());
    List<Part> parts = List.of(new FilePart(Kind.IMAGE, pic.toString()));
    assertThrows(HopException.class, () -> reader.toContents(parts));
  }

  @Test
  void cacheServesAnUnchangedFile() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "fresh");
    long lastModified = Files.getLastModifiedTime(doc).toMillis();
    FileContentCache cache = new FileContentCache();
    cache.put(
        doc.toString(),
        new FileContentCache.Entry(lastModified, "cached".getBytes(StandardCharsets.UTF_8), null));
    LanguageModelChatMeta meta = meta();
    meta.setCacheFileContent(true);

    List<Content> contents =
        reader(meta, cache).toContents(List.of(new FilePart(Kind.FILE, doc.toString())));

    assertEquals("cached", ((TextContent) contents.get(0)).text());
  }

  @Test
  void cacheRejectsAStaleEntry() throws Exception {
    Path doc = Files.writeString(dir.resolve("doc.txt"), "fresh");
    FileContentCache cache = new FileContentCache();
    cache.put(
        doc.toString(),
        new FileContentCache.Entry(1L, "stale".getBytes(StandardCharsets.UTF_8), null));
    LanguageModelChatMeta meta = meta();
    meta.setCacheFileContent(true);

    List<Content> contents =
        reader(meta, cache).toContents(List.of(new FilePart(Kind.FILE, doc.toString())));

    assertEquals("fresh", ((TextContent) contents.get(0)).text());
  }

  @Test
  void cacheEntryWithoutMimeTypeIsNotUsedForImages() throws Exception {
    Path png = Files.write(dir.resolve("pixel.png"), PNG);
    long lastModified = Files.getLastModifiedTime(png).toMillis();
    FileContentCache cache = new FileContentCache();
    cache.put(png.toString(), new FileContentCache.Entry(lastModified, PNG, null));
    LanguageModelChatMeta meta = meta();
    meta.setCacheFileContent(true);

    List<Content> contents =
        reader(meta, cache).toContents(List.of(new FilePart(Kind.IMAGE, png.toString())));

    ImageContent image = (ImageContent) contents.get(0);
    assertEquals("image/png", image.image().mimeType());
  }

  @Test
  void cacheIsBounded() {
    FileContentCache cache = new FileContentCache();
    for (int i = 0; i < FileContentCache.MAX_ENTRIES + 1; i++) {
      cache.put("file-" + i, new FileContentCache.Entry(i, new byte[0], null));
    }
    assertEquals(FileContentCache.MAX_ENTRIES, cache.size());
  }

  /** The start of a PDF file: enough for the MIME type, which goes by the extension. */
  private static final byte[] PDF = "%PDF-1.4\n%%EOF\n".getBytes(StandardCharsets.US_ASCII);

  @Test
  void autoSendsAnImageAsAnImage() throws Exception {
    Path png = Files.write(dir.resolve("pixel.png"), PNG);

    Content content =
        reader(meta(), new FileContentCache()).readAttachment(FileUsage.AUTO, png.toString());

    ImageContent image = (ImageContent) content;
    assertEquals("image/png", image.image().mimeType());
    assertArrayEquals(PNG, Base64.getDecoder().decode(image.image().base64Data()));
  }

  @Test
  void autoSendsAPdfAsAPdf() throws Exception {
    Path pdf = Files.write(dir.resolve("doc.pdf"), PDF);

    Content content =
        reader(meta(), new FileContentCache()).readAttachment(FileUsage.AUTO, pdf.toString());

    PdfFileContent document = (PdfFileContent) content;
    assertEquals("application/pdf", document.pdfFile().mimeType());
    assertArrayEquals(PDF, Base64.getDecoder().decode(document.pdfFile().base64Data()));
  }

  @Test
  void autoSendsAnyOtherFileAsText() throws Exception {
    Path csv = Files.writeString(dir.resolve("data.csv"), "a;b\n1;2");

    Content content =
        reader(meta(), new FileContentCache()).readAttachment(FileUsage.AUTO, csv.toString());

    assertEquals("a;b\n1;2", ((TextContent) content).text());
  }

  @Test
  void textUsageSendsAnyFileAsText() throws Exception {
    Path svg = Files.writeString(dir.resolve("logo.svg"), "<svg/>");

    Content content =
        reader(meta(), new FileContentCache()).readAttachment(FileUsage.TEXT, svg.toString());

    assertEquals("<svg/>", ((TextContent) content).text());
  }

  @Test
  void pdfUsageSendsAPdfWhateverTheExtension() throws Exception {
    Path pdf = Files.write(dir.resolve("download.bin"), PDF);

    Content content =
        reader(meta(), new FileContentCache()).readAttachment(FileUsage.PDF, pdf.toString());

    assertEquals("application/pdf", ((PdfFileContent) content).pdfFile().mimeType());
  }

  @Test
  void imageUsageRefusesAFileThatIsNoImage() throws Exception {
    Path pdf = Files.write(dir.resolve("doc.pdf"), PDF);
    FilePartReader reader = reader(meta(), new FileContentCache());

    HopException e =
        assertThrows(
            HopException.class, () -> reader.readAttachment(FileUsage.IMAGE, pdf.toString()));
    assertTrue(e.getMessage().contains("doc.pdf"), e.getMessage());
  }

  @Test
  void attachmentKeepsTheSizeLimit() throws Exception {
    Path pdf = Files.write(dir.resolve("doc.pdf"), PDF);
    LanguageModelChatMeta meta = meta();
    meta.setMaxFileSizeBytes("4");
    FilePartReader reader = reader(meta, new FileContentCache());

    HopException e =
        assertThrows(
            HopException.class, () -> reader.readAttachment(FileUsage.AUTO, pdf.toString()));
    assertTrue(e.getMessage().contains("doc.pdf"), e.getMessage());
  }

  @Test
  void aCachedTextReadServesALaterImageReadWithItsMimeType() throws Exception {
    Path png = Files.write(dir.resolve("pixel.png"), PNG);
    FileContentCache cache = new FileContentCache();
    LanguageModelChatMeta meta = meta();
    meta.setCacheFileContent(true);
    FilePartReader reader = reader(meta, cache);

    reader.readAttachment(FileUsage.TEXT, png.toString());
    Content content = reader.readAttachment(FileUsage.AUTO, png.toString());

    assertEquals("image/png", ((ImageContent) content).image().mimeType());
    long lastModified = Files.getLastModifiedTime(png).toMillis();
    assertEquals("image/png", cache.get(png.toString(), lastModified).mimeType());
    assertEquals(1, cache.size());
  }

  @Test
  void autoGoesByMimeType() {
    assertEquals(FileUsage.IMAGE, FilePartReader.sentAs(FileUsage.AUTO, "image/jpeg"));
    assertEquals(FileUsage.PDF, FilePartReader.sentAs(FileUsage.AUTO, "application/pdf"));
    assertEquals(FileUsage.TEXT, FilePartReader.sentAs(FileUsage.AUTO, "text/csv"));
    assertEquals(FileUsage.TEXT, FilePartReader.sentAs(FileUsage.AUTO, null));
    assertEquals(FileUsage.PDF, FilePartReader.sentAs(FileUsage.PDF, null));
  }
}
