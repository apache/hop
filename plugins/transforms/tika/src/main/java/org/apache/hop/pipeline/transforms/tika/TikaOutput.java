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

package org.apache.hop.pipeline.transforms.tika;

import com.google.gson.Gson;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.UnsupportedEncodingException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.text.NumberFormat;
import java.text.ParsePosition;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.xml.XMLConstants;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.TransformerConfigurationException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.sax.SAXTransformerFactory;
import javax.xml.transform.sax.TransformerHandler;
import javax.xml.transform.stream.StreamResult;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.logging.ILogChannel;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.tika.config.ServiceLoader;
import org.apache.tika.detect.DefaultDetector;
import org.apache.tika.detect.Detector;
import org.apache.tika.exception.TikaException;
import org.apache.tika.io.TikaInputStream;
import org.apache.tika.metadata.Metadata;
import org.apache.tika.metadata.filter.LegacyKeyMigrationFilter;
import org.apache.tika.mime.MimeTypes;
import org.apache.tika.parser.AutoDetectParser;
import org.apache.tika.parser.DefaultParser;
import org.apache.tika.parser.ParseContext;
import org.apache.tika.parser.Parser;
import org.apache.tika.parser.PasswordProvider;
import org.apache.tika.sax.BodyContentHandler;
import org.apache.tika.sax.ExpandedTitleContentHandler;
import org.xml.sax.ContentHandler;
import org.xml.sax.SAXException;
import org.xml.sax.helpers.DefaultHandler;

public class TikaOutput {

  private final ILogChannel log;
  private final IVariables variables;

  private final ParseContext context;
  private final Detector detector;
  private final Parser parser;

  /** Renames the metadata keys to their Tika 3 names, or <code>null</code> to leave them alone */
  private final LegacyKeyMigrationFilter legacyKeyFilter;

  private Metadata lastMetadata;

  /** Output character encoding, or <code>null</code> for platform default */
  private final String encoding = null;

  private final boolean prettyPrint = false;

  /**
   * @param classLoader the class loader to find the Tika parsers and detectors with
   * @param log the log channel to use
   * @param variables the variables to use
   * @param legacyMetadataKeys true to name the metadata keys the way Tika 3 did
   */
  public TikaOutput(
      ClassLoader classLoader, ILogChannel log, IVariables variables, boolean legacyMetadataKeys) {
    this.log = log;
    this.variables = variables;
    this.legacyKeyFilter = legacyMetadataKeys ? createLegacyKeyFilter() : null;

    // The parsers and detectors are found through the plugin's class loader: the context class
    // loader of a Hop thread doesn't see the jars in the Tika plugin's lib folder.
    //
    ServiceLoader serviceLoader = new ServiceLoader(classLoader);
    MimeTypes mimeTypes = MimeTypes.getDefaultMimeTypes(classLoader);
    detector = new DefaultDetector(mimeTypes, serviceLoader);
    parser =
        new AutoDetectParser(
            detector, new DefaultParser(mimeTypes.getMediaTypeRegistry(), serviceLoader));
    context = new ParseContext();
    context.set(Parser.class, parser);

    // TODO: add the password variable to use as an option in the Tika transform metadata
    //
    context.set(PasswordProvider.class, metadata -> variables.getVariable("TIKA_PASSWORD"));
  }

  private static LegacyKeyMigrationFilter createLegacyKeyFilter() {
    LegacyKeyMigrationFilter.Config config = new LegacyKeyMigrationFilter.Config();
    config.direction = LegacyKeyMigrationFilter.Direction.V4_TO_V3;
    return new LegacyKeyMigrationFilter(config);
  }

  /**
   * Gives the metadata with the key names to output. The given metadata isn't changed: Tika can
   * still be working with it when the document ends.
   */
  private Metadata toOutputMetadata(Metadata metadata) throws TikaException {
    if (legacyKeyFilter == null) {
      return metadata;
    }
    Metadata renamed = new Metadata();
    renamed.putAll(metadata);
    legacyKeyFilter.filter(List.of(renamed));
    return renamed;
  }

  /**
   * Returns a output writer with the given encoding.
   *
   * @see <a href="https://issues.apache.org/jira/browse/TIKA-277">TIKA-277</a>
   * @param output output stream
   * @param encoding output encoding, or <code>null</code> for the platform default
   * @return output writer
   * @throws UnsupportedEncodingException if the given encoding is not supported
   */
  private static Writer getOutputWriter(OutputStream output, String encoding)
      throws UnsupportedEncodingException {
    if (encoding != null) {
      return new OutputStreamWriter(output, encoding);
    } else if (System.getProperty("os.name").toLowerCase().startsWith("mac os x")) {
      // TIKA-324: Override the default encoding on Mac OS X
      return new OutputStreamWriter(output, StandardCharsets.UTF_8);
    } else {
      return new OutputStreamWriter(output);
    }
  }

  /**
   * Returns a transformer handler that serializes incoming SAX events to XHTML or HTML (depending
   * the given method) using the given output encoding.
   *
   * @see <a href="https://issues.apache.org/jira/browse/TIKA-277">TIKA-277</a>
   * @param output output stream
   * @param method "xml" or "html"
   * @param encoding output encoding, or <code>null</code> for the platform default
   * @return {@link System#out} transformer handler
   * @throws TransformerConfigurationException if the transformer can not be created
   */
  private static TransformerHandler getTransformerHandler(
      OutputStream output, String method, String encoding, boolean prettyPrint)
      throws TransformerConfigurationException {
    // The JDK's own XSLT: the provider newInstance() finds on the class path is Saxon 8.7 from
    // lib/core, which rejects the secure-processing attributes below.
    //
    SAXTransformerFactory factory = (SAXTransformerFactory) TransformerFactory.newDefaultInstance();
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
    factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");

    TransformerHandler handler = factory.newTransformerHandler();
    handler.getTransformer().setOutputProperty(OutputKeys.METHOD, method);
    handler.getTransformer().setOutputProperty(OutputKeys.INDENT, prettyPrint ? "yes" : "no");
    if (encoding != null) {
      handler.getTransformer().setOutputProperty(OutputKeys.ENCODING, encoding);
    }
    handler.setResult(new StreamResult(output));
    return handler;
  }

  public final OutputType getXml() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
          throws Exception {
        return getTransformerHandler(output, "xml", encoding, prettyPrint);
      }
    };
  }

  public final OutputType getHTML() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
          throws Exception {
        return new ExpandedTitleContentHandler(
            getTransformerHandler(output, "html", encoding, prettyPrint));
      }
    };
  }

  public final OutputType getTEXT() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
          throws Exception {
        return new BodyContentHandler(getOutputWriter(output, encoding));
      }
    };
  }

  public final OutputType getNO_OUTPUT() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata) {
        return new DefaultHandler();
      }
    };
  }

  public final OutputType getTEXT_MAIN() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
          throws Exception {
        return new BodyContentHandler(getOutputWriter(output, encoding));
      }
    };
  }

  public final OutputType getMETADATA() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
          throws Exception {
        final PrintWriter writer = new PrintWriter(getOutputWriter(output, encoding));
        return new NoDocumentMetHandler(metadata, writer);
      }
    };
  }

  public final OutputType getJSON() {
    return new OutputType() {
      @Override
      protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
          throws Exception {
        final PrintWriter writer = new PrintWriter(getOutputWriter(output, encoding));
        return new NoDocumentJSONMetHandler(metadata, writer);
      }
    };
  }

  public Map<String, OutputType> getFileOutputTypeCodes() {
    Map<String, OutputType> outputTypeMap = new HashMap<>();
    outputTypeMap.put("Plain text", getTEXT());
    outputTypeMap.put("Main content", getTEXT_MAIN());
    outputTypeMap.put("Xml", getXml());
    outputTypeMap.put("HTML", getHTML());
    outputTypeMap.put("JSON", getJSON());
    return outputTypeMap;
  }

  private OutputType getTypeByName(String name) {
    return getFileOutputTypeCodes().get(name);
  }

  public void parse(InputStream in, String outputFormat, OutputStream out) throws Exception {

    TikaInputStream input = TikaInputStream.get(in);
    OutputType type = getTypeByName(outputFormat);
    try {
      lastMetadata = new Metadata();
      type.process(input, out, lastMetadata);
      lastMetadata = toOutputMetadata(lastMetadata);
    } catch (Exception e) {
      throw new HopException("Error processing output type : " + type.toString(), e);
    } finally {
      try {
        input.close();
        out.flush();
      } catch (Exception e) {
        log.logError("Error closing file", e);
      }
    }
  }

  public Metadata getLastMetadata() {
    return lastMetadata;
  }

  public void setLastMetadata(Metadata lastMetadata) {
    this.lastMetadata = lastMetadata;
  }

  private class OutputType {

    public void process(TikaInputStream input, OutputStream output, Metadata metadata)
        throws Exception {
      ContentHandler handler = getContentHandler(output, metadata);
      parser.parse(input, handler, metadata, context);

      // fix for TIKA-596: if a parser doesn't generate
      // XHTML output, the lack of an output document prevents
      // metadata from being output: this fixes that
      if (handler instanceof NoDocumentMetHandler metHandler && !metHandler.metOutput()) {
        metHandler.endDocument();
      }
    }

    protected ContentHandler getContentHandler(OutputStream output, Metadata metadata)
        throws Exception {
      throw new UnsupportedOperationException();
    }
  }

  private class NoDocumentMetHandler extends DefaultHandler {

    protected final Metadata metadata;

    protected PrintWriter writer;

    private boolean metOutput;

    public NoDocumentMetHandler(Metadata metadata, PrintWriter writer) {
      this.metadata = metadata;
      this.writer = writer;
      this.metOutput = false;
    }

    @Override
    public void endDocument() throws SAXException {
      Metadata outputMetadata;
      try {
        outputMetadata = toOutputMetadata(metadata);
      } catch (TikaException e) {
        throw new SAXException("Error renaming the metadata keys", e);
      }
      String[] names = outputMetadata.names();
      Arrays.sort(names);
      outputMetadata(outputMetadata, names);
      writer.flush();
      this.metOutput = true;
    }

    public void outputMetadata(Metadata metadata, String[] names) {
      for (String name : names) {
        for (String value : metadata.getValues(name)) {
          writer.println(name + ": " + value);
        }
      }
    }

    public boolean metOutput() {
      return this.metOutput;
    }
  }

  /** Uses GSON to do the JSON escaping, but does the general JSON glueing ourselves. */
  private class NoDocumentJSONMetHandler extends NoDocumentMetHandler {
    private final NumberFormat formatter;
    private final Gson gson;

    public NoDocumentJSONMetHandler(Metadata metadata, PrintWriter writer) {
      super(metadata, writer);

      formatter = NumberFormat.getInstance();
      gson = new Gson();
    }

    @Override
    public void outputMetadata(Metadata metadata, String[] names) {
      writer.print("{ ");
      boolean first = true;
      for (String name : names) {
        if (!first) {
          writer.println(", ");
        } else {
          first = false;
        }
        gson.toJson(name, writer);
        writer.print(":");
        outputValues(metadata.getValues(name));
      }
      writer.print(" }");
    }

    public void outputValues(String[] values) {
      if (values.length > 1) {
        writer.print("[");
      }
      for (int i = 0; i < values.length; i++) {
        String value = values[i];
        if (i > 0) {
          writer.print(", ");
        }

        if (Utils.isEmpty(value)) {
          writer.print("null");
        } else {
          // Is it a number?
          ParsePosition pos = new ParsePosition(0);
          formatter.parse(value, pos);
          if (value.length() == pos.getIndex()) {
            // It's a number. Remove leading zeros and output
            value = value.replaceFirst("^0+(\\d)", "$1");
            writer.print(value);
          } else {
            // Not a number, escape it
            gson.toJson(value, writer);
          }
        }
      }
      if (values.length > 1) {
        writer.print("]");
      }
    }
  }
}
