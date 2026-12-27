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

package org.apache.hop.pipeline.transforms.csvinput;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import lombok.Getter;
import lombok.Setter;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.vfs2.FileObject;
import org.apache.commons.vfs2.provider.local.LocalFile;
import org.apache.hop.core.CheckResult;
import org.apache.hop.core.ICheckResult;
import org.apache.hop.core.annotations.Transform;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopPluginException;
import org.apache.hop.core.exception.HopTransformException;
import org.apache.hop.core.fileinput.InputFile;
import org.apache.hop.core.injection.Injection;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.vfs.HopVfs;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.lineage.api.IDeclaresLineage;
import org.apache.hop.lineage.model.FileIoContentSchema;
import org.apache.hop.lineage.model.FileIoOperation;
import org.apache.hop.lineage.model.FileIoPathSyntax;
import org.apache.hop.lineage.model.FileIoTabularColumn;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.HopMetadataPropertyType;
import org.apache.hop.metadata.api.IHopMetadataProvider;
import org.apache.hop.pipeline.PipelineMeta;
import org.apache.hop.pipeline.source.ISplittableSource;
import org.apache.hop.pipeline.source.SourceSplit;
import org.apache.hop.pipeline.transform.BaseTransformMeta;
import org.apache.hop.pipeline.transform.TransformMeta;
import org.apache.hop.pipeline.transforms.common.ICsvInputAwareMeta;
import org.apache.hop.pipeline.transforms.file.BaseFileErrorHandling;
import org.apache.hop.pipeline.transforms.fileinput.text.BOMDetector;
import org.apache.hop.pipeline.transforms.fileinput.text.TextFileInputMeta;
import org.apache.hop.resource.IResourceNaming;
import org.apache.hop.resource.ResourceDefinition;
import org.apache.hop.resource.ResourceEntry;
import org.apache.hop.resource.ResourceEntry.ResourceType;
import org.apache.hop.resource.ResourceReference;
import org.apache.hop.staticschema.metadata.SchemaDefinition;
import org.apache.hop.staticschema.util.SchemaDefinitionUtil;

@Transform(
    id = "CSVInput",
    image = "textfileinput.svg",
    name = "i18n::CsvInput.Name",
    description = "i18n::CsvInput.Description",
    categoryDescription = "i18n:org.apache.hop.pipeline.transform:BaseTransform.Category.Input",
    keywords = "i18n::CsvInputMeta.keyword",
    documentationUrl = "/pipeline/transforms/csvinput.html")
@Getter
@Setter
public class CsvInputMeta extends BaseTransformMeta<CsvInput, CsvInputData>
    implements ICsvInputAwareMeta<CsvInputField>, IDeclaresLineage, ISplittableSource {

  private static final Class<?> PKG = CsvInput.class;

  @HopMetadataProperty(
      key = "filename",
      injectionKey = "FILENAME",
      injectionKeyDescription = "CsvInputMeta.Injection.FILENAME")
  private String filename;

  @HopMetadataProperty(
      key = "filename_field",
      injectionKey = "FILENAME_FIELD",
      injectionKeyDescription = "CsvInputMeta.Injection.FILENAME_FIELD")
  private String filenameField;

  @HopMetadataProperty(
      key = "include_filename",
      injectionKey = "INCLUDE_FILENAME",
      injectionKeyDescription = "CsvInputMeta.Injection.INCLUDE_FILENAME")
  private boolean includingFilename;

  @HopMetadataProperty(
      key = "rownum_field",
      injectionKey = "ROW_NUMBER_FIELDNAME",
      injectionKeyDescription = "CsvInputMeta.Injection.ROW_NUMBER_FIELDNAME")
  private String rowNumField;

  @HopMetadataProperty(
      key = "header",
      injectionKey = "HEADER_PRESENT",
      injectionKeyDescription = "CsvInputMeta.Injection.HEADER_PRESENT")
  private boolean headerPresent;

  @HopMetadataProperty(
      key = "separator",
      injectionKey = "DELIMITER",
      injectionKeyDescription = "CsvInputMeta.Injection.DELIMITER")
  private String delimiter;

  @HopMetadataProperty(
      key = "enclosure",
      injectionKey = "ENCLOSURE",
      injectionKeyDescription = "CsvInputMeta.Injection.DELIMITER")
  private String enclosure;

  @Injection(name = "BUFFER_SIZE")
  @HopMetadataProperty(
      key = "buffer_size",
      injectionKey = "BUFFER_SIZE",
      injectionKeyDescription = "CsvInputMeta.Injection.BUFFER_SIZE")
  private String bufferSize;

  @Injection(name = "LAZY_CONVERSION")
  @HopMetadataProperty(
      key = "lazy_conversion",
      injectionKey = "LAZY_CONVERSION",
      injectionKeyDescription = "CsvInputMeta.Injection.LAZY_CONVERSION")
  private boolean lazyConversionActive;

  @Injection(name = "ADD_RESULT")
  @HopMetadataProperty(
      key = "add_filename_result",
      injectionKey = "ADD_RESULT",
      injectionKeyDescription = "CsvInputMeta.Injection.ADD_RESULT")
  private boolean addResult;

  @Injection(name = "RUNNING_IN_PARALLEL")
  @HopMetadataProperty(
      key = "parallel",
      injectionKey = "RUNNING_IN_PARALLEL",
      injectionKeyDescription = "CsvInputMeta.Injection.RUNNING_IN_PARALLEL")
  private boolean runningInParallel;

  @Injection(name = "FILE_ENCODING")
  @HopMetadataProperty(
      key = "encoding",
      injectionKey = "FILE_ENCODING",
      injectionKeyDescription = "CsvInputMeta.Injection.FILE_ENCODING")
  private String encoding;

  @Injection(name = "NEWLINES_IN_FIELDS")
  @HopMetadataProperty(
      key = "newline_possible",
      injectionKey = "NEWLINES_IN_FIELDS",
      injectionKeyDescription = "CsvInputMeta.Injection.NEWLINES_IN_FIELDS")
  private boolean newlinePossibleInFields;

  @Injection(name = "SCHEMA_DEFINITION")
  @HopMetadataProperty(
      key = "schemaDefinition",
      injectionKey = "SCHEMA_DEFINITION",
      injectionKeyDescription = "CsvInputMeta.Injection.SCHEMA_DEFINITION",
      hopMetadataPropertyType = HopMetadataPropertyType.STATIC_SCHEMA_DEFINITION)
  private String schemaDefinition;

  /** Reference to ignore fields tab */
  @Injection(name = "IGNORE_FIELDS")
  @HopMetadataProperty(
      key = "ignoreFields",
      injectionKey = "IGNORE_FIELDS",
      injectionKeyDescription = "CsvInputMeta.Injection.IGNORE_FIELDS")
  public boolean ignoreFields;

  /**
   * Optional Naming Scheme applied to discovered field names when using Get Fields. Empty means
   * auto-apply only when a unique matching scheme exists.
   */
  @HopMetadataProperty(
      key = "namingScheme",
      hopMetadataPropertyType = HopMetadataPropertyType.NAMING_SCHEME)
  private String namingScheme;

  @HopMetadataProperty(
      key = "field",
      groupKey = "fields",
      injectionGroupKey = "INPUT_FIELDS",
      injectionGroupDescription = "CsvInputMeta.Injection.INPUT_FIELDS")
  private List<CsvInputField> inputFields;

  public CsvInputMeta() {
    super();
    this.inputFields = new ArrayList<>();
    this.delimiter = ",";
    this.enclosure = "\"";
    this.headerPresent = true;
    this.lazyConversionActive = false;
    this.addResult = false;
    this.bufferSize = "50000";
  }

  @Override
  public boolean consumesMainInput() {
    return !Utils.isEmpty(getFilenameField());
  }

  @Override
  public boolean canStartWithoutInput() {
    return !consumesMainInput();
  }

  @Override
  public boolean supportsInlineChaining() {
    final var owner = getParentTransformMeta();
    return runningInParallel
        && owner != null
        && owner.getParentPipelineMeta() != null
        && owner.getParentPipelineMeta().findPreviousTransforms(owner).isEmpty();
  }

  @Override
  public List<SourceSplit> planSourceSplits(
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IVariables variables,
      int desiredSplits)
      throws HopException {
    if (desiredSplits <= 0
        || !supportsSourceSplits(variables)
        || !pipelineMeta.findPreviousTransforms(transformMeta).isEmpty()) {
      return List.of();
    }

    String resolvedFilename = variables.resolve(filename);
    if (Utils.isEmpty(resolvedFilename)) {
      return List.of();
    }

    try (FileObject file = HopVfs.getFileObject(resolvedFilename, variables)) {
      if (!(file instanceof LocalFile)) {
        return List.of();
      }
      Path path = Path.of(HopVfs.getFilename(file)).toAbsolutePath().normalize();
      if (!Files.isRegularFile(path) || !Files.isReadable(path)) {
        return List.of();
      }

      int bomSize;
      try (var input = new BufferedInputStream(HopVfs.getInputStream(file))) {
        var bom = new BOMDetector(input);
        if (bom.bomExist() && !StandardCharsets.UTF_8.name().equals(bom.getCharset())) {
          return List.of();
        }
        bomSize = bom.getBomSize();
      }

      return planFileRanges(path, bomSize, desiredSplits);
    } catch (IOException | IllegalArgumentException e) {
      throw new HopException(
          BaseMessages.getString(PKG, "CsvInput.Exception.ErrorPreparingParallelRun"), e);
    }
  }

  boolean supportsSourceSplits(IVariables variables) {
    if (!runningInParallel
        || newlinePossibleInFields
        || !Utils.isEmpty(rowNumField)
        || addResult
        // The descriptor carries the resolved absolute path, not the original filename value.
        || (includingFilename && consumesMainInput())
        || ignoreFields
        || Utils.isEmpty(inputFields)) {
      return false;
    }

    String resolvedEncoding = variables.resolve(encoding);
    Charset charset;
    try {
      charset =
          Utils.isEmpty(resolvedEncoding)
              ? Charset.defaultCharset()
              : Charset.forName(resolvedEncoding);
    } catch (IllegalArgumentException e) {
      return false;
    }
    if (!StandardCharsets.UTF_8.equals(charset)
        && !StandardCharsets.US_ASCII.equals(charset)
        && !StandardCharsets.ISO_8859_1.equals(charset)) {
      return false;
    }

    // The existing multi-byte matcher does not refill at a partial match. Starting a new
    // range shifts buffer boundaries, so only single-byte delimiters/enclosures are safe.
    return isSplitSafeSeparator(variables.resolve(delimiter), charset)
        && (Utils.isEmpty(enclosure)
            || isSplitSafeSeparator(variables.resolve(enclosure), charset));
  }

  private static boolean isSplitSafeSeparator(String value, Charset charset) {
    return !Utils.isEmpty(value)
        && value.length() == 1
        && value.charAt(0) != '\r'
        && value.charAt(0) != '\n'
        && charset.newEncoder().canEncode(value)
        && value.getBytes(charset).length == 1;
  }

  private static List<SourceSplit> planFileRanges(Path path, int bomSize, int desiredSplits)
      throws IOException {
    try (var input = new RandomAccessFile(path.toFile(), "r")) {
      long size = input.length();
      if (size <= bomSize) {
        return List.of();
      }

      int count = (int) Math.min(size, desiredSplits);
      String location = path.toString();
      List<SourceSplit> splits = new ArrayList<>();
      // Share the remainder across cumulative targets, without rounding away the file tail.
      long quotient = size / count;
      long remainder = size % count;
      long start = 0;
      final var scanner = new RowBoundaryScanner(input, size);
      for (int i = 1; i < count; i++) {
        long target = i * quotient + (i * remainder + count / 2) / count;
        if (target <= Math.max(start, bomSize)) {
          continue;
        }
        long boundary = scanner.nextRowStart(target);
        if (boundary >= size) {
          break;
        }
        splits.add(new SourceSplit(location, start, boundary));
        start = boundary;
      }
      splits.add(new SourceSplit(location, start, size));
      return List.copyOf(splits);
    }
  }

  private static final class RowBoundaryScanner {
    private final RandomAccessFile file;
    private final long size;
    private final byte[] buffer = new byte[8192];
    private long bufferStart;
    private int bufferLength;

    private RowBoundaryScanner(RandomAccessFile file, long size) {
      this.file = file;
      this.size = size;
    }

    private long nextRowStart(long target) throws IOException {
      // A boundary cannot be inside a run of newline bytes: the parser can consume several
      // of them together. Reuse read-ahead for nearby targets and seek over untouched regions.
      boolean afterLineBreak = false;
      for (long position = target - 1; position < size; position++) {
        if (position >= bufferStart + bufferLength) {
          file.seek(position);
          bufferStart = position;
          bufferLength = file.read(buffer);
          if (bufferLength < 0) {
            return size;
          }
        }
        final byte value = buffer[(int) (position - bufferStart)];
        final boolean lineBreak = value == '\r' || value == '\n';
        if (!lineBreak && afterLineBreak) {
          return position;
        }
        afterLineBreak = lineBreak;
      }
      return size;
    }
  }

  @Override
  public String getMainInputRequirementHint() {
    return BaseMessages.getString(PKG, "CsvInputDialog.FilenameField.Label");
  }

  public void getFields(
      IRowMeta rowMeta,
      String origin,
      IRowMeta[] info,
      TransformMeta nextTransform,
      IVariables variables,
      IHopMetadataProvider metadataProvider)
      throws HopTransformException {
    try {
      rowMeta.clear(); // Start with a clean slate, eats the input

      if (ignoreFields) {

        try {
          SchemaDefinition loadedSchemaDefinition =
              (new SchemaDefinitionUtil())
                  .loadSchemaDefinition(metadataProvider, getSchemaDefinition());
          if (loadedSchemaDefinition != null) {
            IRowMeta r = loadedSchemaDefinition.getRowMeta();
            if (r != null) {
              for (int i = 0; i < r.size(); i++) {
                IValueMeta v = r.getValueMeta(i);
                if (lazyConversionActive) {
                  v.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
                }
                v.setStringEncoding(variables.resolve(encoding));

                // In case we want to convert Strings...
                // Using a copy of the valueMeta object means that the inner and outer
                // representation
                // format
                // is the same.
                // Preview will show the data the same way as we read it.
                // This layout is then taken further down the road by the metadata through the
                // pipeline.
                //
                IValueMeta storageMetadata = ValueMetaFactory.createParseMeta(v);
                v.setStorageMetadata(storageMetadata);

                v.setOrigin(origin);

                rowMeta.addValueMeta(v);
              }
            }
          }
        } catch (HopTransformException | HopPluginException e) {
          // ignore any errors here.
        }
      } else {
        for (CsvInputField inputField : inputFields) {
          int fieldType = inputField.getType();
          if (fieldType == IValueMeta.TYPE_NONE) {
            fieldType = IValueMeta.TYPE_STRING;
          }
          IValueMeta valueMeta = ValueMetaFactory.createValueMeta(inputField.getName(), fieldType);
          valueMeta.setConversionMask(inputField.getFormat());
          valueMeta.setLength(inputField.getLength());
          valueMeta.setPrecision(inputField.getPrecision());
          valueMeta.setConversionMask(inputField.getFormat());
          valueMeta.setDecimalSymbol(inputField.getDecimalSymbol());
          valueMeta.setGroupingSymbol(inputField.getGroupSymbol());
          valueMeta.setCurrencySymbol(inputField.getCurrencySymbol());
          valueMeta.setTrimType(inputField.getTrimType());
          if (lazyConversionActive) {
            valueMeta.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
          }
          valueMeta.setStringEncoding(variables.resolve(encoding));

          // In case we want to convert Strings...
          // Using a copy of the valueMeta object means that the inner and outer representation
          // format
          // is the same.
          // Preview will show the data the same way as we read it.
          // This layout is then taken further down the road by the metadata through the pipeline.
          //
          IValueMeta storageMetadata = ValueMetaFactory.createParseMeta(valueMeta);
          valueMeta.setStorageMetadata(storageMetadata);

          valueMeta.setOrigin(origin);

          rowMeta.addValueMeta(valueMeta);
        }
      }

      if (!Utils.isEmpty(filenameField) && includingFilename) {
        IValueMeta filenameMeta = new ValueMetaString(filenameField);
        filenameMeta.setOrigin(origin);
        if (lazyConversionActive) {
          filenameMeta.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
          filenameMeta.setStorageMetadata(new ValueMetaString(filenameField));
        }
        rowMeta.addValueMeta(filenameMeta);
      }

      if (!Utils.isEmpty(rowNumField)) {
        IValueMeta rowNumMeta = new ValueMetaInteger(rowNumField);
        rowNumMeta.setLength(10);
        rowNumMeta.setOrigin(origin);
        rowMeta.addValueMeta(rowNumMeta);
      }
    } catch (Exception e) {
      throw new HopTransformException(e);
    }
  }

  /**
   * {@link org.apache.hop.pipeline.transforms.common.ICsvInputAwareMeta} declares a covariant
   * clone(), so this override is required even though it only delegates.
   */
  @Override
  public CsvInputMeta clone() {
    return (CsvInputMeta) super.clone();
  }

  @Override
  public BaseFileErrorHandling getErrorHandling() {
    return null;
  }

  @Override
  public String getErrorCountField() {
    return "";
  }

  @Override
  public String getErrorFieldsField() {
    return "";
  }

  @Override
  public String getErrorTextField() {
    return "";
  }

  @Override
  public boolean isErrorLineSkipped() {
    return false;
  }

  @Override
  public boolean isIncludeFilename() {
    return false;
  }

  @Override
  public boolean isIncludeRowNumber() {
    return false;
  }

  @Override
  public String getLength() {
    return "";
  }

  @Override
  public void check(
      List<ICheckResult> remarks,
      PipelineMeta pipelineMeta,
      TransformMeta transformMeta,
      IRowMeta prev,
      String[] input,
      String[] output,
      IRowMeta info,
      IVariables variables,
      IHopMetadataProvider metadataProvider) {
    // Same split as the dialog and CsvInput.init(): a previous hop means the filename comes from a
    // field, otherwise a static filename is used.
    if (input != null && input.length > 0) {
      checkFilenameFromField(remarks, transformMeta, prev, variables);
    } else {
      checkStaticFilename(remarks, transformMeta, prev, variables);
    }
  }

  private void checkFilenameFromField(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      IRowMeta prev,
      IVariables variables) {
    remarks.add(
        new CheckResult(
            ICheckResult.TYPE_RESULT_OK,
            BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.TransformRecevingData2"),
            transformMeta));

    if (prev == null || prev.isEmpty()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.NotReceivingFields"),
              transformMeta));
      return;
    }

    remarks.add(
        new CheckResult(
            ICheckResult.TYPE_RESULT_OK,
            BaseMessages.getString(
                PKG, "CsvInputMeta.CheckResult.TransformRecevingData", prev.size() + ""),
            transformMeta));
    remarks.add(checkFilenameField(transformMeta, prev, variables));
  }

  private CheckResult checkFilenameField(
      TransformMeta transformMeta, IRowMeta prev, IVariables variables) {
    if (Utils.isEmpty(filenameField)) {
      return new CheckResult(
          ICheckResult.TYPE_RESULT_ERROR,
          BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.FilenameFieldMissing"),
          transformMeta);
    }

    String resolvedField = variables != null ? variables.resolve(filenameField) : filenameField;
    if (prev.indexOfValue(resolvedField) < 0) {
      return new CheckResult(
          ICheckResult.TYPE_RESULT_ERROR,
          BaseMessages.getString(
              PKG, "CsvInputMeta.CheckResult.FilenameFieldNotFound", resolvedField),
          transformMeta);
    }

    return new CheckResult(
        ICheckResult.TYPE_RESULT_OK,
        BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.FilenameFieldOk", resolvedField),
        transformMeta);
  }

  private void checkStaticFilename(
      List<ICheckResult> remarks,
      TransformMeta transformMeta,
      IRowMeta prev,
      IVariables variables) {
    if (prev == null || prev.isEmpty()) {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_OK,
              BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.NotReceivingFields"),
              transformMeta));
    } else {
      remarks.add(
          new CheckResult(
              ICheckResult.TYPE_RESULT_ERROR,
              BaseMessages.getString(
                  PKG, "CsvInputMeta.CheckResult.TransformRecevingData", prev.size() + ""),
              transformMeta));
    }

    remarks.add(
        new CheckResult(
            ICheckResult.TYPE_RESULT_OK,
            BaseMessages.getString(
                PKG, "CsvInputMeta.CheckResult.NoInputReceivedFromOtherTransforms"),
            transformMeta));
    remarks.add(checkStaticFilenameSpecified(transformMeta, variables));
  }

  private CheckResult checkStaticFilenameSpecified(
      TransformMeta transformMeta, IVariables variables) {
    String resolvedFilename = variables != null ? variables.resolve(filename) : filename;
    if (Utils.isEmpty(resolvedFilename)) {
      return new CheckResult(
          ICheckResult.TYPE_RESULT_ERROR,
          BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.FilenameMissing"),
          transformMeta);
    }
    return new CheckResult(
        ICheckResult.TYPE_RESULT_OK,
        BaseMessages.getString(PKG, "CsvInputMeta.CheckResult.FilenameOk"),
        transformMeta);
  }

  @Override
  public List<ResourceReference> getResourceDependencies(
      IVariables variables, TransformMeta transformMeta) {

    List<ResourceReference> references = new ArrayList<>(5);

    ResourceReference reference = new ResourceReference(transformMeta);
    references.add(reference);
    if (!Utils.isEmpty(filename)) {
      // Add the filename to the references, including a reference to this
      // transform meta data.
      //
      reference.getEntries().add(new ResourceEntry(variables.resolve(filename), ResourceType.FILE));
    }
    return references;
  }

  public void setFields(CsvInputField[] fields) {
    this.inputFields.clear();
    this.inputFields.addAll(List.of(fields));
  }

  /**
   * @param variables the variable variables to use
   * @param definitions The definitions
   * @param iResourceNaming The resource naming to use
   * @param metadataProvider the metadataProvider in which non-hop metadata could reside.
   * @return the filename of the exported resource
   */
  @Override
  public String exportResources(
      IVariables variables,
      Map<String, ResourceDefinition> definitions,
      IResourceNaming iResourceNaming,
      IHopMetadataProvider metadataProvider)
      throws HopException {
    try {
      // The object that we're modifying here is a copy of the original!
      // So let's change the filename from relative to absolute by grabbing the file object...
      // In case the name of the file comes from previous transforms, forget about this!
      //
      if (Utils.isEmpty(filenameField) && !Utils.isEmpty(filename)) {
        // From : ${Internal.Pipeline.Filename.Directory}/../foo/bar.csv
        // To : /home/matt/test/files/foo/bar.csv
        //
        FileObject fileObject = HopVfs.getFileObject(variables.resolve(filename), variables);

        // If the file doesn't exist, forget about this effort too!
        //
        if (fileObject.exists()) {
          // Convert to an absolute path...
          //
          filename = iResourceNaming.nameResource(fileObject, variables, true);

          return filename;
        }
      }
      return null;
    } catch (Exception e) {
      throw new HopException(e);
    }
  }

  @Override
  public boolean supportsErrorHandling() {
    return true;
  }

  @Override
  public String getFileType() {
    return "CSV";
  }

  @Override
  public List<InputFile> getInputFiles() {
    if (StringUtils.isNotEmpty(filenameField) || StringUtils.isEmpty(filename)) {
      return List.of();
    }
    List<InputFile> inputFiles = new ArrayList<>();
    InputFile inputFile = new InputFile();
    inputFiles.add(inputFile);
    inputFile.setFileName(filename);
    return inputFiles;
  }

  @Override
  public String getEscapeCharacter() {
    return "";
  }

  @Override
  public boolean isBreakInEnclosureAllowed() {
    return false;
  }

  @Override
  public int getFileFormatTypeNr() {
    return TextFileInputMeta.FILE_FORMAT_MIXED;
  }

  @Override
  public boolean hasHeader() {
    return isHeaderPresent();
  }

  @Override
  public int getNrHeaderLines() {
    return isHeaderPresent() ? 1 : 0;
  }

  /**
   * This is the file to get the header from for the "Get Fields" button.
   *
   * @param variables the {@link PipelineMeta}
   * @return The header file object
   */
  @Override
  public FileObject getHeaderFileObject(IVariables variables) throws HopFileException {
    List<InputFile> inputFiles = getInputFiles();
    if (inputFiles.isEmpty()) {
      return null;
    }
    String headerFileName = variables.resolve(inputFiles.getFirst().getFileName());
    return HopVfs.getFileObject(headerFileName, variables);
  }

  /** The layout of the file this transform reads, the same for a run and for a publication. */
  public FileIoContentSchema readContentSchema() {
    if (inputFields == null || inputFields.isEmpty()) {
      return null;
    }
    List<FileIoTabularColumn> cols = new ArrayList<>();
    for (CsvInputField f : inputFields) {
      cols.add(
          new FileIoTabularColumn(
              f.getName(),
              ValueMetaFactory.getValueMetaName(f.getType()),
              f.getLength(),
              f.getPrecision(),
              null,
              FileIoPathSyntax.DELIMITED,
              false));
    }
    return new FileIoContentSchema("csv", cols, List.of());
  }

  /** The file this transform reads, with its layout; none when the name comes from a field. */
  @Override
  public List<IDeclaresLineage.Declaration> declaredLineage(
      IVariables variables, IRowMeta inputRowMeta) {
    String file = variables.resolve(filename);
    if (Utils.isEmpty(file) || !Utils.isEmpty(filenameField)) {
      return List.of();
    }
    return List.of(
        new IDeclaresLineage.DeclaredFile(FileIoOperation.READ, file, readContentSchema()));
  }
}
