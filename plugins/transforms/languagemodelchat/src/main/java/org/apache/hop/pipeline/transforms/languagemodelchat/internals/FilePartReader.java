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

import static org.apache.commons.lang3.StringUtils.isBlank;
import static org.apache.commons.lang3.StringUtils.isNotBlank;
import static org.apache.hop.pipeline.transforms.languagemodelchat.internals.ui.i18nUtil.i18n;

import dev.langchain4j.data.message.Content;
import dev.langchain4j.data.message.ImageContent;
import dev.langchain4j.data.message.PdfFileContent;
import dev.langchain4j.data.message.TextContent;
import java.nio.charset.Charset;
import java.nio.charset.IllegalCharsetNameException;
import java.nio.charset.UnsupportedCharsetException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.vfs2.FileObject;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.pipeline.transforms.languagemodelchat.FileUsage;
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.FilePart;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.Kind;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.Part;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.TextPart;

/**
 * Turns resolved prompt parts into langchain4j message contents, reading {{file:}} and {{image:}}
 * references and the file named by the file field through Hop VFS. Text files become text content
 * decoded with the configured encoding, images become base64 image content with a detected MIME
 * type, and PDF files become base64 PDF content. Reads are capped at the configured maximum file
 * size and can be cached by path and last-modified time.
 */
public class FilePartReader {

  public static final String PDF_MIME_TYPE = "application/pdf";

  /** Image and PDF MIME types by lower-case file extension, when the VFS content info has none. */
  private static final Map<String, String> MIME_TYPES =
      Map.of(
          "png", "image/png",
          "jpg", "image/jpeg",
          "jpeg", "image/jpeg",
          "gif", "image/gif",
          "webp", "image/webp",
          "bmp", "image/bmp",
          "svg", "image/svg+xml",
          "pdf", PDF_MIME_TYPE);

  private final IVariables variables;
  private final long maxFileSizeBytes;
  private final Charset charset;
  private final boolean cacheEnabled;
  private final FileContentCache cache;

  public FilePartReader(LanguageModelChatMeta meta, IVariables variables, FileContentCache cache)
      throws HopException {
    this.variables = variables;
    this.maxFileSizeBytes = parseMaxFileSize(meta.getMaxFileSizeBytes());
    String encoding = isBlank(meta.getFileEncoding()) ? "UTF-8" : meta.getFileEncoding().trim();
    try {
      this.charset = Charset.forName(encoding);
    } catch (IllegalCharsetNameException | UnsupportedCharsetException e) {
      throw new HopException(i18n("LanguageModelChat.FilePartReader.InvalidEncoding", encoding), e);
    }
    this.cacheEnabled = meta.isCacheFileContent();
    this.cache = cache;
  }

  /** The configured maximum file size in bytes, or the default when blank. */
  private static long parseMaxFileSize(String configured) throws HopException {
    if (isBlank(configured)) {
      return LanguageModelChatMeta.DEFAULT_MAX_FILE_SIZE_BYTES;
    }
    try {
      long value = Long.parseLong(configured.trim());
      if (value <= 0) {
        throw new NumberFormatException("not positive");
      }
      return value;
    } catch (NumberFormatException e) {
      throw new HopException(
          i18n("LanguageModelChat.FilePartReader.InvalidMaxFileSize", configured), e);
    }
  }

  /**
   * Builds the message contents for the resolved parts. Blank text parts and file references whose
   * row field held no value are skipped; an empty result means the row is skipped.
   */
  public List<Content> toContents(List<Part> parts) throws HopException {
    List<Content> contents = new ArrayList<>();
    for (Part part : parts) {
      if (part instanceof TextPart text) {
        if (isNotBlank(text.text())) {
          contents.add(TextContent.from(text.text()));
        }
      } else if (part instanceof FilePart file && file.path() != null) {
        contents.add(
            readFile(file.kind() == Kind.IMAGE ? FileUsage.IMAGE : FileUsage.TEXT, file.path()));
      }
    }
    return contents;
  }

  /**
   * Reads the file at {@code path} as the content to attach after the prompt: as text, an image or
   * a PDF document, or by its MIME type with {@link FileUsage#AUTO}.
   */
  public Content readAttachment(FileUsage usage, String path) throws HopException {
    return readFile(usage == null ? FileUsage.AUTO : usage, path);
  }

  private Content readFile(FileUsage usage, String path) throws HopException {
    FileObject file;
    try {
      file = HopVfs.getFileObject(path, variables);
    } catch (Exception e) {
      throw new HopException(i18n("LanguageModelChat.FilePartReader.FileNotFound", path), e);
    }
    try {
      if (!file.exists()) {
        throw new HopException(i18n("LanguageModelChat.FilePartReader.FileNotFound", path));
      }
      long size = file.getContent().getSize();
      if (size > maxFileSizeBytes) {
        throw tooLarge(path, size);
      }
      long lastModified = file.getContent().getLastModifiedTime();
      FileContentCache.Entry cached = cacheEnabled ? cache.get(path, lastModified) : null;
      byte[] data = cached == null ? readBytes(file, path) : cached.data();
      String mimeType = null;
      if (usage != FileUsage.TEXT) {
        // A text read of the same path cached no MIME type: detect it now, without reading again.
        mimeType = cached != null && cached.mimeType() != null ? cached.mimeType() : mimeType(file);
      }
      if (cacheEnabled && (cached == null || (cached.mimeType() == null && mimeType != null))) {
        cache.put(path, new FileContentCache.Entry(lastModified, data, mimeType));
      }
      return switch (sentAs(usage, mimeType)) {
        case IMAGE -> {
          if (mimeType == null || !mimeType.startsWith("image/")) {
            throw new HopException(i18n("LanguageModelChat.FilePartReader.UnknownImageType", path));
          }
          yield ImageContent.from(Base64.getEncoder().encodeToString(data), mimeType);
        }
        case PDF -> PdfFileContent.from(Base64.getEncoder().encodeToString(data), PDF_MIME_TYPE);
        default -> TextContent.from(new String(data, charset));
      };
    } catch (HopException e) {
      throw e;
    } catch (Exception e) {
      throw new HopException(
          i18n("LanguageModelChat.FilePartReader.FileReadError", path, e.getMessage()), e);
    } finally {
      try {
        file.close();
      } catch (Exception e) {
        // Nothing useful to do when closing a VFS file fails after the read.
      }
    }
  }

  /** How a file is sent: {@link FileUsage#AUTO} goes by the MIME type, anything else as chosen. */
  static FileUsage sentAs(FileUsage usage, String mimeType) {
    if (usage != FileUsage.AUTO) {
      return usage;
    }
    if (mimeType != null && mimeType.startsWith("image/")) {
      return FileUsage.IMAGE;
    }
    return PDF_MIME_TYPE.equals(mimeType) ? FileUsage.PDF : FileUsage.TEXT;
  }

  private HopException tooLarge(String path, long size) {
    return new HopException(
        i18n(
            "LanguageModelChat.FilePartReader.FileTooLarge",
            path,
            Long.toString(size),
            Long.toString(maxFileSizeBytes)));
  }

  /**
   * Reads at most maxFileSizeBytes + 1 bytes, so an oversized file fails instead of being loaded in
   * full. The size check above already rejects files whose VFS size is known.
   */
  private byte[] readBytes(FileObject file, String path) throws Exception {
    int limit = (int) Math.min(maxFileSizeBytes + 1, Integer.MAX_VALUE - 8L);
    try (var inputStream = HopVfs.getInputStream(file)) {
      byte[] data = inputStream.readNBytes(limit);
      if (data.length > maxFileSizeBytes) {
        throw tooLarge(path, data.length);
      }
      return data;
    }
  }

  /**
   * The MIME type of an image or PDF file: from the VFS content info, else from the file extension.
   * Null for any other file.
   */
  private static String mimeType(FileObject file) throws Exception {
    String mimeType = file.getContent().getContentInfo().getContentType();
    if (isNotBlank(mimeType) && (mimeType.startsWith("image/") || PDF_MIME_TYPE.equals(mimeType))) {
      return mimeType;
    }
    String name = file.getName().getBaseName();
    int dot = name.lastIndexOf('.');
    return dot < 0 ? null : MIME_TYPES.get(name.substring(dot + 1).toLowerCase(Locale.ROOT));
  }
}
