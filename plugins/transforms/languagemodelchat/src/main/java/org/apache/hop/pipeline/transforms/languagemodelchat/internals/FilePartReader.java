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
import org.apache.hop.pipeline.transforms.languagemodelchat.LanguageModelChatMeta;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.FilePart;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.Kind;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.Part;
import org.apache.hop.pipeline.transforms.languagemodelchat.internals.PromptTemplate.TextPart;

/**
 * Turns resolved prompt parts into langchain4j message contents, reading {{file:}} and {{image:}}
 * references through Hop VFS. Text files become text content decoded with the configured encoding,
 * images become base64 image content with a detected MIME type. Reads are capped at the configured
 * maximum file size and can be cached by path and last-modified time.
 */
public class FilePartReader {

  /** Image MIME types by lower-case file extension, when the VFS content info has none. */
  private static final Map<String, String> IMAGE_MIME_TYPES =
      Map.of(
          "png", "image/png",
          "jpg", "image/jpeg",
          "jpeg", "image/jpeg",
          "gif", "image/gif",
          "webp", "image/webp",
          "bmp", "image/bmp",
          "svg", "image/svg+xml");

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
        contents.add(readFile(file.kind(), file.path()));
      }
    }
    return contents;
  }

  private Content readFile(Kind kind, String path) throws HopException {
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
      if (cached != null && kind == Kind.IMAGE && cached.mimeType() == null) {
        // A text read of the same path cached no MIME type: read again as an image.
        cached = null;
      }
      byte[] data = cached == null ? null : cached.data();
      String mimeType = cached == null ? null : cached.mimeType();
      if (data == null) {
        data = readBytes(file, path);
        if (kind == Kind.IMAGE) {
          mimeType = detectMimeType(file, path);
        }
        if (cacheEnabled) {
          cache.put(path, new FileContentCache.Entry(lastModified, data, mimeType));
        }
      }
      return kind == Kind.IMAGE
          ? ImageContent.from(Base64.getEncoder().encodeToString(data), mimeType)
          : TextContent.from(new String(data, charset));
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

  private String detectMimeType(FileObject file, String path) throws Exception {
    String mimeType = file.getContent().getContentInfo().getContentType();
    if (isNotBlank(mimeType) && mimeType.startsWith("image/")) {
      return mimeType;
    }
    String name = file.getName().getBaseName();
    int dot = name.lastIndexOf('.');
    if (dot >= 0) {
      String fromExtension = IMAGE_MIME_TYPES.get(name.substring(dot + 1).toLowerCase(Locale.ROOT));
      if (fromExtension != null) {
        return fromExtension;
      }
    }
    throw new HopException(i18n("LanguageModelChat.FilePartReader.UnknownImageType", path));
  }
}
