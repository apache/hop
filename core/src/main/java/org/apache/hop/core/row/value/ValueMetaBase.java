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

package org.apache.hop.core.row.value;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.BooleanNode;
import com.fasterxml.jackson.databind.node.DecimalNode;
import com.fasterxml.jackson.databind.node.DoubleNode;
import com.fasterxml.jackson.databind.node.LongNode;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.StringReader;
import java.io.UnsupportedEncodingException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.net.InetAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Blob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.text.Collator;
import java.text.DecimalFormat;
import java.text.DecimalFormatSymbols;
import java.text.NumberFormat;
import java.text.ParseException;
import java.text.ParsePosition;
import java.text.SimpleDateFormat;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.Locale;
import java.util.Objects;
import java.util.TimeZone;
import java.util.concurrent.atomic.AtomicLong;
import javax.annotation.Nullable;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.Const;
import org.apache.hop.core.database.DatabaseMeta;
import org.apache.hop.core.database.IDatabase;
import org.apache.hop.core.database.types.JdbcDateValues;
import org.apache.hop.core.exception.HopDatabaseException;
import org.apache.hop.core.exception.HopEofException;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.exception.HopFileException;
import org.apache.hop.core.exception.HopRuntimeException;
import org.apache.hop.core.exception.HopValueException;
import org.apache.hop.core.json.HopJson;
import org.apache.hop.core.logging.LogChannel;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.ValueDataUtil;
import org.apache.hop.core.util.EnvUtil;
import org.apache.hop.core.util.JsonUtil;
import org.apache.hop.core.util.Utils;
import org.apache.hop.core.variables.IVariables;
import org.apache.hop.core.xml.XmlHandler;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;
import org.apache.hop.metadata.api.IIntCodeConverter;
import org.json.simple.JSONObject;
import org.w3c.dom.Node;

public class ValueMetaBase implements IValueMeta {

  private static final String MSG_UNKNOWN_STORAGE_TYPE = " : Unknown storage type ";
  private static final String MSG_SPECIFIED = " specified.";
  private static final String MSG_DATA_TYPE_ERROR =
      " : There was a data type error: the data type of ";
  private static final String MSG_FOR_VALUE = " for value [";
  private static final String MSG_OBJECT = " object [";
  private static final String MSG_DOES_NOT_CORRESPOND = "] does not correspond to value meta [";
  private static final String MSG_UNKNOWN_TYPE = " : Unknown type ";
  private static final String CONST_UNEXPECTED_CONVERSION =
      "Unexpected conversion error while converting value [";
  private static final String CONST_STRING_TO_NUMBER =
      " : couldn't convert String to number : non-numeric character found at position ";
  private static final String CONST_INDEX = "index";
  private static final String CONST_VALUE = "value";
  private static final String CONST_STORAGE_META = "storage-meta";
  private static final String CONST_LENGTH = "length";
  private static final String CONST_PRECISION = "precision";

  // Keys of the field settings in the JSON form of the metadata (storeMetaInJson)
  private static final String JSON_ORIGIN = "origin";
  private static final String JSON_COMMENTS = "comments";
  private static final String JSON_DECIMAL_SYMBOL = "decimalSymbol";
  private static final String JSON_GROUPING_SYMBOL = "groupingSymbol";
  private static final String JSON_CURRENCY_SYMBOL = "currencySymbol";
  private static final String JSON_ROUNDING_TYPE = "roundingType";
  private static final String JSON_TRIM_TYPE = "trimType";
  private static final String JSON_DATE_FORMAT_LENIENT = "dateFormatLenient";
  private static final String JSON_DATE_FORMAT_LOCALE = "dateFormatLocale";
  private static final String JSON_DATE_FORMAT_TIME_ZONE = "dateFormatTimeZone";
  private static final String JSON_LENIENT_STRING_TO_NUMBER = "lenientStringToNumber";
  private static final String JSON_STRING_ENCODING = "stringEncoding";
  private static final String JSON_CASE_INSENSITIVE = "caseInsensitive";
  private static final String JSON_COLLATOR_DISABLED = "collatorDisabled";
  private static final String JSON_COLLATOR_LOCALE = "collatorLocale";
  private static final String JSON_COLLATOR_STRENGTH = "collatorStrength";
  private static final String JSON_SORTED_DESCENDING = "sortedDescending";
  private static final String JSON_OUTPUT_PADDING = "outputPaddingEnabled";
  private static final String CONST_COLLATOR_STRENGTH = "collator_strength";
  private static final String CONST_FALSE = "false";
  private static final String CONST_CANNOT_CONVERT =
      " : I can't convert the specified value to data type : ";

  // region Default Numeric Types Parse Format
  public static final String DEFAULT_INTEGER_PARSE_MASK =
      Const.NVL(EnvUtil.getSystemProperty(Const.HOP_DEFAULT_INTEGER_FORMAT), "####0");
  public static final String DEFAULT_NUMBER_PARSE_MASK =
      Const.NVL(EnvUtil.getSystemProperty(Const.HOP_DEFAULT_NUMBER_FORMAT), "####0.0#########");
  public static final String DEFAULT_BIGNUMBER_PARSE_MASK =
      Const.NVL(
          EnvUtil.getSystemProperty(Const.HOP_DEFAULT_BIGNUMBER_FORMAT),
          "######0.0###################");

  public static final String DEFAULT_DATE_PARSE_MASK =
      Const.NVL(
          EnvUtil.getSystemProperty(Const.HOP_DEFAULT_DATE_FORMAT), "yyyy/MM/dd HH:mm:ss.SSS");
  public static final String DEFAULT_TIMESTAMP_PARSE_MASK =
      Const.NVL(
          EnvUtil.getSystemProperty(Const.HOP_DEFAULT_TIMESTAMP_FORMAT),
          "yyyy/MM/dd HH:mm:ss.SSSSSSSSS");
  // endregion

  // region Default Types Format
  public static final String DEFAULT_INTEGER_FORMAT_MASK;
  public static final String DEFAULT_NUMBER_FORMAT_MASK;

  static {
    DEFAULT_INTEGER_FORMAT_MASK =
        Const.NVL(EnvUtil.getSystemProperty(Const.HOP_DEFAULT_INTEGER_FORMAT), "####0;-####0");
    DEFAULT_NUMBER_FORMAT_MASK =
        Const.NVL(
            EnvUtil.getSystemProperty(Const.HOP_DEFAULT_NUMBER_FORMAT),
            "####0.0#########;-####0.0#########");
  }

  public static final String DEFAULT_BIG_NUMBER_FORMAT_MASK =
      Const.NVL(
          EnvUtil.getSystemProperty(Const.HOP_DEFAULT_BIGNUMBER_FORMAT),
          "######0.0###################;-######0.0###################");

  public static final String DEFAULT_DATE_FORMAT_MASK =
      Const.NVL(
          EnvUtil.getSystemProperty(Const.HOP_DEFAULT_DATE_FORMAT), "yyyy/MM/dd HH:mm:ss.SSS");

  public static final String DEFAULT_TIMESTAMP_FORMAT_MASK =
      Const.NVL(
          EnvUtil.getSystemProperty(Const.HOP_DEFAULT_TIMESTAMP_FORMAT),
          "yyyy/MM/dd HH:mm:ss.SSSSSSSSS");
  // endregion

  // region ValueMetaBase Attributesequals(
  public static final Class<?> PKG = Const.class;

  public static final String XML_META_TAG = "value-meta";
  public static final String XML_DATA_TAG = "value-data";

  public static final String COMPATIBLE_DATE_FORMAT_PATTERN = "yyyy/MM/dd HH:mm:ss.SSS";

  /**
   * Counts every {@link #setName(String)} call that changes a non-empty name. RowMeta uses it to
   * know when its name index can be trusted without rescanning: as long as the count is unchanged
   * no named value meta anywhere was renamed. Naming a value meta that had no name yet (as {@code
   * ValueMetaFactory.createValueMeta(name, type)} does) does not count.
   */
  private static final AtomicLong NAME_CHANGES = new AtomicLong();

  /**
   * @return the number of times a value meta with a non-empty name was renamed so far
   */
  public static long getNameChanges() {
    return NAME_CHANGES.get();
  }

  @HopMetadataProperty(key = "name")
  protected String name;

  @HopMetadataProperty(key = CONST_LENGTH)
  protected int length;

  @HopMetadataProperty(key = CONST_PRECISION)
  protected int precision;

  @HopMetadataProperty(key = "type", intCodeConverter = ValueTypeCodeConverter.class)
  protected int type;

  @HopMetadataProperty(key = "trim_type", intCodeConverter = TrimTypeCodeConverter.class)
  protected int trimType;

  @Getter
  @Setter
  @HopMetadataProperty(key = "roundingType")
  protected String roundingType;

  // The storage-type isn't meant to be serialized as metadata
  protected int storageType;

  protected String origin;
  protected String comments;

  /** Don't serialize the index to JSON for now */
  @JsonIgnore protected Object[] index;

  @HopMetadataProperty(key = "mask")
  protected String conversionMask;

  protected String stringEncoding;

  @HopMetadataProperty(key = "decimal")
  protected String decimalSymbol;

  @HopMetadataProperty(key = "group")
  protected String groupingSymbol;

  @HopMetadataProperty(key = "currency")
  protected String currencySymbol;

  protected int collatorStrength;
  protected boolean caseInsensitive;
  protected boolean collatorDisabled;
  protected boolean sortedDescending;
  protected boolean outputPaddingEnabled;
  protected boolean largeTextField;
  protected Locale collatorLocale;
  @JsonIgnore protected Collator collator;
  protected Locale dateFormatLocale;
  protected TimeZone dateFormatTimeZone;
  protected boolean dateFormatLenient;
  protected boolean lenientStringToNumber;
  protected boolean emptyStringAndNullAreDifferent;

  @JsonIgnore protected SimpleDateFormat dateFormat;
  @JsonIgnore protected boolean dateFormatChanged;

  @JsonIgnore protected DecimalFormat decimalFormat;
  @JsonIgnore protected boolean decimalFormatChanged;

  @JsonIgnore protected IValueMeta storageMetadata;
  @JsonIgnore protected boolean identicalFormat;

  @JsonIgnore protected IValueMeta conversionMetadata;

  @JsonIgnore boolean singleByteEncoding;

  @JsonIgnore protected long numberOfBinaryStringConversions;

  @JsonIgnore protected boolean bigNumberFormatting;

  // get & store original result set meta data for later use
  // @see java.sql.ResultSetMetaData
  //
  @JsonIgnore protected int originalColumnType;
  @JsonIgnore protected String originalColumnTypeName;
  @JsonIgnore protected int originalPrecision;
  @JsonIgnore protected int originalScale;
  @JsonIgnore protected boolean originalAutoIncrement;
  @JsonIgnore protected int originalNullable;
  @JsonIgnore protected boolean originalSigned;

  protected boolean ignoreWhitespace;

  protected final Comparator<Object> comparator;

  /** The trim type codes */
  public static final String[] trimTypeCode = {"none", "left", "right", "both"};

  /** The trim description */
  public static final String[] trimTypeDesc = {
    BaseMessages.getString(PKG, "ValueMeta.TrimType.None"),
    BaseMessages.getString(PKG, "ValueMeta.TrimType.Left"),
    BaseMessages.getString(PKG, "ValueMeta.TrimType.Right"),
    BaseMessages.getString(PKG, "ValueMeta.TrimType.Both")
  };

  /** The Rounding type codes */
  public static final String[] roundingTypeCode = {
    "unnecessary", "ceiling", "down", "floor", "half_down", "half_even", "half_up", "up"
  };

  /** The Rounding description */
  public static final String[] roundingTypeDesc = {
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.Unnecessary"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.Ceiling"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.Down"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.Floor"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.HalfDown"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.HalfEven"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.HalfUp"),
    BaseMessages.getString(PKG, "ValueMeta.RoundingType.Up"),
  };

  // endregion

  protected ValueMetaBase() {
    this(null, IValueMeta.TYPE_NONE, -1, -1);
  }

  protected ValueMetaBase(String name) {
    this(name, IValueMeta.TYPE_NONE, -1, -1);
  }

  /**
   * Creates value metadata for components compiled against the legacy public constructor.
   *
   * @param name the field name
   * @param type the value type
   * @deprecated Retained for binary compatibility. Use {@link
   *     ValueMetaFactory#createValueMeta(String, int)} for type-specific value metadata in new
   *     code.
   */
  @Deprecated(since = "2.21")
  public ValueMetaBase(String name, int type) {
    this(name, type, -1, -1);
  }

  protected ValueMetaBase(String name, int type, Comparator<Object> comparator) {
    this(name, type, -1, -1, comparator);
  }

  protected ValueMetaBase(String name, int type, int length, int precision) {
    this(name, type, length, precision, null);
  }

  protected ValueMetaBase(
      String name, int type, int length, int precision, Comparator<Object> comparator) {
    this.name = name;
    this.type = type;
    this.length = length;
    this.precision = precision;
    this.storageType = STORAGE_TYPE_NORMAL;
    this.sortedDescending = false;
    this.outputPaddingEnabled = false;
    this.decimalSymbol = "" + Const.getDefaultDecimalSeparator();
    this.groupingSymbol = "" + Const.getDefaultGroupingSeparator();
    this.currencySymbol = "" + Const.getDefaultCurrencySymbol();
    // FORMAT, not Locale.getDefault(): the latter is the interface language once DISPLAY and
    // FORMAT are split, and a field with no explicit date locale must follow the regional
    // settings rather than the GUI language.
    this.dateFormatLocale = Locale.getDefault(Locale.Category.FORMAT);
    this.collatorDisabled = true;
    // FORMAT for the same reason: sort order is a regional setting, and a sort must not change
    // with the GUI language or differ between Hop GUI and hop-run.
    this.collatorLocale = Locale.getDefault(Locale.Category.FORMAT);
    this.collator = Collator.getInstance(this.collatorLocale);
    this.collatorStrength = 0;
    this.dateFormatTimeZone = TimeZone.getDefault();
    this.identicalFormat = true;
    this.bigNumberFormatting = true;
    this.lenientStringToNumber = defaultLenientStringToNumber();
    this.emptyStringAndNullAreDifferent =
        convertStringToBoolean(
            Const.NVL(System.getProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "N"), "N"));

    this.comparator = comparator;
    determineSingleByteEncoding();
    setDefaultConversionMask();
  }

  protected ValueMetaBase(Node node) throws HopException {
    this();
    this.type = getType(XmlHandler.getTagValue(node, "type"));
    loadBaseValueMetaFromXml(this, node);
  }

  public static void loadBaseValueMetaFromXml(IValueMeta valueMeta, Node node) throws HopException {
    int storageType = getStorageType(XmlHandler.getTagValue(node, "storagetype"));
    valueMeta.setStorageType(storageType);

    switch (storageType) {
      case STORAGE_TYPE_INDEXED:
        Node indexNode = XmlHandler.getSubNode(node, CONST_INDEX);
        int nrIndexes = XmlHandler.countNodes(indexNode, CONST_VALUE);
        Object[] index = new Object[nrIndexes];

        for (int i = 0; i < index.length; i++) {
          Node valueNode = XmlHandler.getSubNodeByNr(indexNode, CONST_VALUE, i);
          String valueString = XmlHandler.getNodeValue(valueNode);
          if (Utils.isEmpty(valueString)) {
            index[i] = null;
          } else {
            switch (valueMeta.getType()) {
              case TYPE_STRING:
                index[i] = valueString;
                break;
              case TYPE_NUMBER:
                index[i] = Double.parseDouble(valueString);
                break;
              case TYPE_INTEGER:
                index[i] = Long.parseLong(valueString);
                break;
              case TYPE_DATE:
                index[i] = XmlHandler.stringToDate(valueString);
                break;
              case TYPE_BIGNUMBER:
                index[i] = new BigDecimal(valueString);
                break;
              case TYPE_BOOLEAN:
                index[i] = "Y".equalsIgnoreCase(valueString);
                break;
              case TYPE_BINARY:
                index[i] = XmlHandler.stringToBinary(valueString);
                break;
              default:
                throw new HopException(
                    valueMeta
                        + " : Unable to de-serialize index storage type from XML for data type "
                        + valueMeta.getTypeDesc());
            }
          }
        }
        valueMeta.setIndex(index);
        break;

      case STORAGE_TYPE_BINARY_STRING:
        // Load the storage meta data...
        //
        Node storageMetaNode = XmlHandler.getSubNode(node, CONST_STORAGE_META);
        Node storageValueMetaNode = XmlHandler.getSubNode(storageMetaNode, XML_META_TAG);
        if (storageValueMetaNode != null) {
          int storageValueType = getType(XmlHandler.getTagValue(storageValueMetaNode, "type"));
          IValueMeta storageValueMeta = ValueMetaFactory.createValueMeta(storageValueType);
          loadBaseValueMetaFromXml(storageValueMeta, storageValueMetaNode);
          valueMeta.setStorageMetadata(storageValueMeta);
        }
        break;

      default:
        break;
    }

    valueMeta.setName(XmlHandler.getTagValue(node, "name"));
    valueMeta.setLength(Integer.parseInt(XmlHandler.getTagValue(node, CONST_LENGTH)));
    valueMeta.setPrecision(Integer.parseInt(XmlHandler.getTagValue(node, CONST_PRECISION)));
    valueMeta.setOrigin(XmlHandler.getTagValue(node, "origin"));
    valueMeta.setComments(XmlHandler.getTagValue(node, "comments"));
    valueMeta.setConversionMask(XmlHandler.getTagValue(node, "conversion_Mask"));
    valueMeta.setDecimalSymbol(XmlHandler.getTagValue(node, "decimal_symbol"));
    valueMeta.setGroupingSymbol(XmlHandler.getTagValue(node, "grouping_symbol"));
    valueMeta.setCurrencySymbol(XmlHandler.getTagValue(node, "currency_symbol"));
    valueMeta.setTrimType(getTrimTypeByCode(XmlHandler.getTagValue(node, "trim_type")));
    valueMeta.setCaseInsensitive(
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "case_insensitive")));
    valueMeta.setCollatorDisabled(
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "collator_disabled")));
    if (XmlHandler.getTagValue(node, CONST_COLLATOR_STRENGTH) != null) {
      valueMeta.setCollatorStrength(
          Integer.parseInt(XmlHandler.getTagValue(node, CONST_COLLATOR_STRENGTH)));
    }
    valueMeta.setSortedDescending(
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "sort_descending")));
    valueMeta.setOutputPaddingEnabled(
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "output_padding")));
    valueMeta.setDateFormatLenient(
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "date_format_lenient")));
    String dateFormatLocaleString = XmlHandler.getTagValue(node, "date_format_locale");
    if (!Utils.isEmpty(dateFormatLocaleString)) {
      valueMeta.setDateFormatLocale(EnvUtil.createLocale(dateFormatLocaleString));
    }
    String dateTimeZoneString = XmlHandler.getTagValue(node, "date_format_timezone");
    if (!Utils.isEmpty(dateTimeZoneString)) {
      valueMeta.setDateFormatTimeZone(EnvUtil.createTimeZone(dateTimeZoneString));
    } else {
      valueMeta.setDateFormatTimeZone(TimeZone.getDefault());
    }
    valueMeta.setLenientStringToNumber(
        "Y".equalsIgnoreCase(XmlHandler.getTagValue(node, "lenient_string_to_number")));
    // Absent on metadata written before string encoding was stored. Leaving it unset keeps the
    // previous "no encoding" behavior.
    String stringEncoding = XmlHandler.getTagValue(node, "string_encoding");
    if (!Utils.isEmpty(stringEncoding)) {
      valueMeta.setStringEncoding(stringEncoding);
    }
  }

  /**
   * Create a new Value meta object.
   *
   * @param inputStream
   * @throws HopFileException
   * @throws HopEofException
   * @deprecated in favor of a combination of {@link ValueMetaFactory}.createValueMeta() and the
   *     loadMetaData() method.
   */
  @Deprecated(since = "2.0")
  protected ValueMetaBase(DataInputStream inputStream) throws HopFileException {
    this();
    try {
      type = inputStream.readInt();
    } catch (EOFException e) {
      throw new HopEofException(e);
    } catch (IOException e) {
      throw new HopFileException(this + " : Unable to read value metadata from input stream", e);
    }

    readMetaData(inputStream);
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (o == null || getClass() != o.getClass()) return false;
    ValueMetaBase that = (ValueMetaBase) o;
    return getLength() == that.getLength()
        && getPrecision() == that.getPrecision()
        && type == that.type
        && trimType == that.trimType
        && ((roundingType == null && that.roundingType == null)
            || (roundingType != null && roundingType.equals(that.roundingType)))
        && storageType == that.storageType
        && collatorStrength == that.collatorStrength
        && caseInsensitive == that.caseInsensitive
        && collatorDisabled == that.collatorDisabled
        && sortedDescending == that.sortedDescending
        && outputPaddingEnabled == that.outputPaddingEnabled
        && largeTextField == that.largeTextField
        && dateFormatLenient == that.dateFormatLenient
        && lenientStringToNumber == that.lenientStringToNumber
        && emptyStringAndNullAreDifferent == that.emptyStringAndNullAreDifferent
        && Objects.equals(name, that.name)
        && Objects.equals(conversionMask, that.conversionMask)
        && Objects.equals(stringEncoding, that.stringEncoding)
        && Objects.equals(decimalSymbol, that.decimalSymbol)
        && Objects.equals(groupingSymbol, that.groupingSymbol)
        && Objects.equals(currencySymbol, that.currencySymbol)
        && Objects.equals(collatorLocale, that.collatorLocale)
        && Objects.equals(dateFormatLocale, that.dateFormatLocale)
        && Objects.equals(dateFormatTimeZone, that.dateFormatTimeZone);
  }

  @Override
  public int hashCode() {
    // Only the values equals() compares, or equal value metadata would hash differently.
    // Use the getters: getPrecision() is fixed for Integer, Binary, String and Boolean.
    return Objects.hash(
        name,
        getLength(),
        getPrecision(),
        type,
        trimType,
        roundingType,
        storageType,
        conversionMask,
        stringEncoding,
        decimalSymbol,
        groupingSymbol,
        currencySymbol,
        collatorStrength,
        caseInsensitive,
        collatorDisabled,
        sortedDescending,
        outputPaddingEnabled,
        largeTextField,
        collatorLocale,
        dateFormatLocale,
        dateFormatTimeZone,
        dateFormatLenient,
        lenientStringToNumber,
        emptyStringAndNullAreDifferent);
  }

  public static final String[] SINGLE_BYTE_ENCODINGS = {
    "ISO8859_1",
    "Cp1252",
    "ASCII",
    "Cp037",
    "Cp273",
    "Cp277",
    "Cp278",
    "Cp280",
    "Cp284",
    "Cp285",
    "Cp297",
    "Cp420",
    "Cp424",
    "Cp437",
    "Cp500",
    "Cp737",
    "Cp775",
    "Cp850",
    "Cp852",
    "Cp855",
    "Cp856",
    "Cp857",
    "Cp858",
    "Cp860",
    "Cp861",
    "Cp862",
    "Cp863",
    "Cp865",
    "Cp866",
    "Cp869",
    "Cp870",
    "Cp871",
    "Cp875",
    "Cp918",
    "Cp921",
    "Cp922",
    "Cp1140",
    "Cp1141",
    "Cp1142",
    "Cp1143",
    "Cp1144",
    "Cp1145",
    "Cp1146",
    "Cp1147",
    "Cp1148",
    "Cp1149",
    "Cp1250",
    "Cp1251",
    "Cp1253",
    "Cp1254",
    "Cp1255",
    "Cp1257",
    "ISO8859_2",
    "ISO8859_3",
    "ISO8859_5",
    "ISO8859_5",
    "ISO8859_6",
    "ISO8859_7",
    "ISO8859_8",
    "ISO8859_9",
    "ISO8859_13",
    "ISO8859_15",
    "ISO8859_15_FDIS",
    "MacCentralEurope",
    "MacCroatian",
    "MacCyrillic",
    "MacDingbat",
    "MacGreek",
    "MacHebrew",
    "MacIceland",
    "MacRoman",
    "MacRomania",
    "MacSymbol",
    "MacTurkish",
    "MacUkraine",
  };

  protected void setDefaultConversionMask() {
    // Set some sensible default mask on the numbers
    //
    switch (getType()) {
      case TYPE_INTEGER:
        setConversionMask(DEFAULT_INTEGER_FORMAT_MASK);
        break;
      case TYPE_NUMBER:
        setConversionMask(DEFAULT_NUMBER_FORMAT_MASK);
        break;
      case TYPE_BIGNUMBER:
        setConversionMask(DEFAULT_BIG_NUMBER_FORMAT_MASK);

        setGroupingSymbol(null);
        setDecimalSymbol("."); // For backward compatibility reasons!
        break;
      default:
        // does nothing
    }
  }

  protected void determineSingleByteEncoding() {
    singleByteEncoding = false;

    Charset cs;
    if (Utils.isEmpty(stringEncoding)) {
      cs = Charset.defaultCharset();
    } else {
      cs = Charset.forName(stringEncoding);
    }

    // See if the default character set for input is single byte encoded.
    //
    for (String charSetEncoding : SINGLE_BYTE_ENCODINGS) {
      if (cs.toString().equalsIgnoreCase(charSetEncoding)) {
        singleByteEncoding = true;
        break;
      }
    }
  }

  @Override
  public ValueMetaBase clone() {
    try {
      ValueMetaBase valueMeta = (ValueMetaBase) super.clone();
      valueMeta.dateFormat = null;
      valueMeta.decimalFormat = null;
      if (dateFormatLocale != null) {
        valueMeta.dateFormatLocale = (Locale) dateFormatLocale.clone();
      }
      if (dateFormatTimeZone != null) {
        valueMeta.dateFormatTimeZone = (TimeZone) dateFormatTimeZone.clone();
      }
      if (storageMetadata != null) {
        valueMeta.storageMetadata = storageMetadata.clone();
      }
      if (conversionMetadata != null) {
        valueMeta.conversionMetadata = conversionMetadata.clone();
      }

      valueMeta.compareStorageAndActualFormat();

      return valueMeta;
    } catch (CloneNotSupportedException e) {
      return null;
    }
  }

  /**
   * @return the comments
   */
  @Override
  public String getComments() {
    return comments;
  }

  /**
   * @param comments the comments to set
   */
  @Override
  public void setComments(String comments) {
    this.comments = comments;
  }

  /**
   * @return the index
   */
  @Override
  public Object[] getIndex() {
    return index;
  }

  /**
   * @param index the index to set
   */
  @Override
  public void setIndex(Object[] index) {
    this.index = index;
  }

  /**
   * @return the length
   */
  @Override
  public int getLength() {
    return length;
  }

  /**
   * @param length the length to set
   */
  @Override
  public void setLength(int length) {
    this.length = length;
  }

  /**
   * @param length the length to set
   */
  @Override
  public void setLength(int length, int precision) {
    this.length = length;
    this.precision = precision;
  }

  /**
   * @return
   */
  boolean isLengthInvalidOrZero() {
    return this.length < 1;
  }

  /**
   * @return the name
   */
  @Override
  public String getName() {
    return name;
  }

  /**
   * @param name the name to set
   */
  @Override
  public void setName(String name) {
    String previous = this.name;
    this.name = name;
    if (previous != null && !previous.isEmpty() && !previous.equals(name)) {
      NAME_CHANGES.incrementAndGet();
    }
  }

  /**
   * @return the origin
   */
  @Override
  public String getOrigin() {
    return origin;
  }

  /**
   * @param origin the origin to set
   */
  @Override
  public void setOrigin(String origin) {
    this.origin = origin;
  }

  /**
   * @return the precision
   */
  @Override
  public int getPrecision() {
    // For backward compatibility we need to tweak a bit...
    //
    if (isInteger() || isBinary()) {
      return 0;
    }
    if (isString() || isBoolean()) {
      return -1;
    }

    return precision;
  }

  /**
   * @param precision the precision to set
   */
  @Override
  public void setPrecision(int precision) {
    this.precision = precision;
  }

  /**
   * @return the storageType
   */
  @Override
  public int getStorageType() {
    return storageType;
  }

  /**
   * @param storageType the storageType to set
   */
  @Override
  public void setStorageType(int storageType) {
    this.storageType = storageType;
  }

  @Override
  @JsonIgnore
  public boolean isStorageNormal() {
    return storageType == STORAGE_TYPE_NORMAL;
  }

  @Override
  @JsonIgnore
  public boolean isStorageIndexed() {
    return storageType == STORAGE_TYPE_INDEXED;
  }

  @Override
  @JsonIgnore
  public boolean isStorageBinaryString() {
    return storageType == STORAGE_TYPE_BINARY_STRING;
  }

  /**
   * @return the type
   */
  @Override
  public int getType() {
    return type;
  }

  /**
   * @return the conversionMask
   */
  @Override
  public String getConversionMask() {
    return conversionMask;
  }

  /**
   * @param conversionMask the conversionMask to set
   */
  @Override
  public void setConversionMask(String conversionMask) {
    this.conversionMask = conversionMask;
    dateFormatChanged = true;
    decimalFormatChanged = true;
    compareStorageAndActualFormat();
  }

  /**
   * @return the encoding
   */
  @Override
  public String getStringEncoding() {
    return stringEncoding;
  }

  /**
   * @param encoding the encoding to set
   */
  @Override
  public void setStringEncoding(String encoding) {
    this.stringEncoding = encoding;
    determineSingleByteEncoding();
    compareStorageAndActualFormat();
  }

  /**
   * @return the decimalSymbol
   */
  @Override
  public String getDecimalSymbol() {
    return decimalSymbol;
  }

  /**
   * @param decimalSymbol the decimalSymbol to set
   */
  @Override
  public void setDecimalSymbol(String decimalSymbol) {
    this.decimalSymbol = decimalSymbol;
    decimalFormatChanged = true;
    compareStorageAndActualFormat();
  }

  /**
   * @return the groupingSymbol
   */
  @Override
  public String getGroupingSymbol() {
    return groupingSymbol;
  }

  /**
   * @param groupingSymbol the groupingSymbol to set
   */
  @Override
  public void setGroupingSymbol(String groupingSymbol) {
    this.groupingSymbol = groupingSymbol;
    decimalFormatChanged = true;
    compareStorageAndActualFormat();
  }

  /**
   * @return the currencySymbol
   */
  @Override
  public String getCurrencySymbol() {
    return currencySymbol;
  }

  /**
   * @param currencySymbol the currencySymbol to set
   */
  @Override
  public void setCurrencySymbol(String currencySymbol) {
    this.currencySymbol = currencySymbol;
    decimalFormatChanged = true;
  }

  /**
   * @return the caseInsensitive
   */
  @Override
  public boolean isCaseInsensitive() {
    return caseInsensitive;
  }

  /**
   * @param caseInsensitive the caseInsensitive to set
   */
  @Override
  public void setCaseInsensitive(boolean caseInsensitive) {
    this.caseInsensitive = caseInsensitive;
  }

  /**
   * @return the collatorDisabled
   */
  @Override
  public boolean isCollatorDisabled() {
    return collatorDisabled;
  }

  /**
   * @param collatorDisabled the collatorDisabled to set
   */
  @Override
  public void setCollatorDisabled(boolean collatorDisabled) {
    this.collatorDisabled = collatorDisabled;
  }

  @Override
  public Locale getCollatorLocale() {
    return this.collatorLocale;
  }

  /** sets the collator Locale */
  @Override
  public void setCollatorLocale(Locale locale) {
    // Update the collator only if required
    if (collatorLocale == null || !collatorLocale.equals(locale)) {
      this.collatorLocale = locale;
      this.collator = Collator.getInstance(locale);
    }
  }

  /** get the collatorStrength */
  @Override
  public int getCollatorStrength() {
    return collatorStrength;
  }

  /**
   * @param collatorStrength the collatorStrength to set
   */
  @Override
  public void setCollatorStrength(int collatorStrength) throws IllegalArgumentException {
    try {
      if (collator != null) {
        this.collator.setStrength(collatorStrength);
        this.collatorStrength = collatorStrength;
      }
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(" : Collator strength must be an int between 0 and 3. ");
    }
  }

  /**
   * @return the sortedDescending
   */
  @Override
  public boolean isSortedDescending() {
    return sortedDescending;
  }

  /**
   * @param sortedDescending the sortedDescending to set
   */
  @Override
  public void setSortedDescending(boolean sortedDescending) {
    this.sortedDescending = sortedDescending;
  }

  /**
   * @return true if output padding is enabled (padding to specified length)
   */
  @Override
  public boolean isOutputPaddingEnabled() {
    return outputPaddingEnabled;
  }

  /**
   * @param outputPaddingEnabled Set to true if output padding is to be enabled (padding to
   *     specified length)
   */
  @Override
  public void setOutputPaddingEnabled(boolean outputPaddingEnabled) {
    this.outputPaddingEnabled = outputPaddingEnabled;
  }

  /**
   * @return true if this is a large text field (CLOB, TEXT) with arbitrary length.
   */
  @Override
  public boolean isLargeTextField() {
    return largeTextField;
  }

  /**
   * @param largeTextField Set to true if this is to be a large text field (CLOB, TEXT) with
   *     arbitrary length.
   */
  @Override
  public void setLargeTextField(boolean largeTextField) {
    this.largeTextField = largeTextField;
  }

  /**
   * @return the dateFormatLenient
   */
  @Override
  public boolean isDateFormatLenient() {
    return dateFormatLenient;
  }

  /**
   * @param dateFormatLenient the dateFormatLenient to set
   */
  @Override
  public void setDateFormatLenient(boolean dateFormatLenient) {
    this.dateFormatLenient = dateFormatLenient;
    dateFormatChanged = true;
  }

  /**
   * @return the dateFormatLocale
   */
  @Override
  public Locale getDateFormatLocale() {
    return dateFormatLocale;
  }

  /**
   * @param dateFormatLocale the dateFormatLocale to set
   */
  @Override
  public void setDateFormatLocale(Locale dateFormatLocale) {
    this.dateFormatLocale = dateFormatLocale;
    dateFormatChanged = true;
  }

  // DATE + STRING

  protected synchronized String convertDateToString(Date date) {
    if (date == null) {
      return null;
    }

    return getDateFormat().format(date);
  }

  protected synchronized String convertDateToCompatibleString(Date date) {
    if (date == null) {
      return null;
    }
    // If a date format already exists use it otherwise use the compatible date format. That one is
    // made here: a SimpleDateFormat is not thread safe and value metas on other threads use it too.
    SimpleDateFormat format = getDateFormat();
    if (format == null) {
      format = new SimpleDateFormat(COMPATIBLE_DATE_FORMAT_PATTERN);
    }
    return format.format(date);
  }

  public synchronized Date convertStringToDate(String string) throws HopValueException {
    string = Const.trimToType(string, getTrimType()); // see if trimming needs
    // to be performed before
    // conversion

    if (Utils.isEmpty(string)) {
      return null;
    }

    try {
      ParsePosition pp = new ParsePosition(0);
      Date result = getDateFormat(TYPE_DATE).parse(string, pp);
      if (pp.getErrorIndex() >= 0) {
        // error happen
        throw new ParseException(string, pp.getErrorIndex());
      }
      // some chars can be after pp.getIndex(). That means, not full value was parsed. For example,
      // for value
      // "25-03-1918 11:54" and format "dd-MM-yyyy", value will be "25-03-1918 00:00" without any
      // exception.
      // If there are only spaces after pp.getIndex() - that means full values was parsed
      return result;
    } catch (ParseException e) {
      String dateFormatString = (getDateFormat() != null) ? getDateFormat().toPattern() : "null";
      throw new HopValueException(
          this
              + " : couldn't convert string ["
              + string
              + "] to a date using format ["
              + dateFormatString
              + "] on offset location "
              + e.getErrorOffset(),
          e);
    }
  }

  // DATE + NUMBER

  protected Double convertDateToNumber(Date date) {
    return (double) date.getTime();
  }

  protected Date convertNumberToDate(Double number) {
    return new Date(number.longValue());
  }

  // DATE + INTEGER

  protected Long convertDateToInteger(Date date) {
    return date.getTime();
  }

  protected Date convertIntegerToDate(Long number) {
    return new Date(number);
  }

  // DATE + BIGNUMBER

  protected BigDecimal convertDateToBigNumber(Date date) {
    return new BigDecimal(date.getTime());
  }

  protected Date convertBigNumberToDate(BigDecimal number) {
    return new Date(number.longValue());
  }

  public synchronized String convertNumberToString(Double number) throws HopValueException {
    if (number == null) {
      if (!outputPaddingEnabled || length < 1) {
        return null;
      } else {
        // Return strings padded to the specified length...
        // This is done for backward compatibility with 2.5.x
        // We just optimized this a bit...
        //
        String[] emptyPaddedStrings = Const.getEmptyPaddedStrings();
        if (length < emptyPaddedStrings.length) {
          return emptyPaddedStrings[length];
        } else {
          return Const.rightPad("", length);
        }
      }
    }

    try {
      DecimalFormat format = getDecimalFormat(false);

      // When conversion masks are different, we must ensure the number precision is not lost
      if (this.conversionMask != null
          && storageMetadata != null
          && !this.conversionMask.equals(storageMetadata.getConversionMask())) {
        format.setMaximumFractionDigits(50);
      }
      return format.format(number);
    } catch (Exception e) {
      throw new HopValueException(this + " : couldn't convert Number to String ", e);
    }
  }

  protected synchronized String convertNumberToCompatibleString(Double number) {
    if (number == null) {
      return null;
    }
    return Double.toString(number);
  }

  protected synchronized Double convertStringToNumber(String string) throws HopValueException {
    string = Const.trimToType(string, getTrimType()); // see if trimming needs
    // to be performed before
    // conversion

    if (Utils.isEmpty(string)) {
      return null;
    }

    try {
      return parseStringAsNumber(string, getDecimalFormat(false)).doubleValue();
    } catch (Exception e) {
      throw new HopValueException(this + " : couldn't convert String to number ", e);
    }
  }

  /**
   * Parses {@code string} with {@code format}.
   *
   * <p>{@link DecimalFormat} accepts only its locale negative prefix. JSON, data grids and
   * calculator constants use an ASCII hyphen-minus ({@code '-'}), while some locales use {@code
   * U+2212} or a bidi mark in front of the sign. When parsing rejects the first character, a
   * leading ASCII or Unicode minus is rewritten to that prefix and parsing is tried once more.
   */
  private Number parseStringAsNumber(String string, DecimalFormat format)
      throws HopValueException, ParseException {
    if (lenientStringToNumber) {
      try {
        return format.parse(string);
      } catch (ParseException first) {
        String adapted = alignLeadingMinus(string, format);
        if (adapted.equals(string)) {
          throw first;
        }
        return format.parse(adapted);
      }
    }

    ParsePosition parsePosition = new ParsePosition(0);
    Number number = format.parse(string, parsePosition);
    if (number != null && parsePosition.getIndex() >= string.length()) {
      return number;
    }
    if (parsePosition.getIndex() == 0) {
      String adapted = alignLeadingMinus(string, format);
      if (!adapted.equals(string)) {
        ParsePosition retry = new ParsePosition(0);
        Number retried = format.parse(adapted, retry);
        if (retried != null && retry.getIndex() >= adapted.length()) {
          return retried;
        }
      }
    }
    throw new HopValueException(
        this
            + CONST_STRING_TO_NUMBER
            + (parsePosition.getIndex() + 1)
            + MSG_FOR_VALUE
            + string
            + "]");
  }

  /**
   * Rewrites a leading ASCII hyphen-minus or Unicode minus ({@code U+2212}) to {@code format}'s
   * negative prefix when they differ. Leading whitespace is left in place.
   */
  static String alignLeadingMinus(String string, DecimalFormat format) {
    if (string == null || string.isEmpty() || format == null) {
      return string;
    }
    String prefix = format.getNegativePrefix();
    if (prefix == null || prefix.isEmpty()) {
      return string;
    }
    int start = 0;
    while (start < string.length() && Character.isWhitespace(string.charAt(start))) {
      start++;
    }
    if (start >= string.length() || string.startsWith(prefix, start)) {
      return string;
    }
    char sign = string.charAt(start);
    if (sign != '-' && sign != '\u2212') {
      return string;
    }
    return string.substring(0, start) + prefix + string.substring(start + 1);
  }

  public String convertJsonToString(JsonNode jsonNode) throws HopValueException {
    try {
      ObjectMapper objectMapper = HopJson.newMapper();
      return objectMapper.writeValueAsString(jsonNode);
    } catch (Exception e) {
      throw new HopValueException("Error converting JSON value to String", e);
    }
  }

  public JsonNode convertStringToJson(String jsonString) throws HopValueException {
    try {
      ObjectMapper objectMapper =
          JsonMapper.builder().enable(JsonReadFeature.ALLOW_UNQUOTED_FIELD_NAMES).build();
      return objectMapper.readTree(jsonString);
    } catch (Exception e) {
      throw new HopValueException("Error converting string to JSON value: '" + jsonString + "'", e);
    }
  }

  @Override
  public synchronized SimpleDateFormat getDateFormat() {
    return getDateFormat(getType());
  }

  private synchronized SimpleDateFormat getDateFormat(int valueMetaType) {
    // If we have a Date that is represented as a String
    // In that case we can set the format of the original Date on the String
    // value metadata in the form of a conversion metadata object.
    // That way, we can always convert from Date to String and back without a
    // problem, no matter how complex the format was.
    // As such, we should return the date SimpleDateFormat of the conversion
    // metadata.
    //
    if (conversionMetadata != null) {
      return conversionMetadata.getDateFormat();
    }

    if (dateFormat == null || dateFormatChanged) {
      // This may not become static as the class is not thread-safe!
      dateFormat = new SimpleDateFormat();

      String mask = this.getMask(valueMetaType);

      // Do we have a locale?
      //
      // Compared against the FORMAT category, not against Locale.getDefault(): that one carries the
      // interface language, so a locale deliberately picked on the field would be dismissed as "no
      // locale set" whenever it happened to match the language, and the field would silently follow
      // the regional settings instead of the choice.
      //
      if (dateFormatLocale == null
          || dateFormatLocale.equals(Locale.getDefault(Locale.Category.FORMAT))) {
        if (mask != null) {
          dateFormat = new SimpleDateFormat(mask);
        }
      } else {
        if (mask == null) {
          mask = dateFormat.toPattern();
        }
        dateFormat = new SimpleDateFormat(mask, dateFormatLocale);
      }

      // Do we have a time zone?
      //
      if (dateFormatTimeZone != null) {
        dateFormat.setTimeZone(dateFormatTimeZone);
      }

      // Set the conversion leniency as well
      //
      dateFormat.setLenient(dateFormatLenient);

      dateFormatChanged = false;
    }

    return dateFormat;
  }

  @Override
  public synchronized DecimalFormat getDecimalFormat() {
    return getDecimalFormat(false);
  }

  @Override
  public synchronized DecimalFormat getDecimalFormat(boolean useBigDecimal) {
    // If we have an Integer that is represented as a String
    // In that case we can set the format of the original Integer on the String
    // value metadata in the form of a conversion metadata object.
    // That way, we can always convert from Integer to String and back without a
    // problem, no matter how complex the format was.
    // As such, we should return the decimal format of the conversion metadata.
    //
    if (conversionMetadata != null) {
      return conversionMetadata.getDecimalFormat(useBigDecimal);
    }

    // Calculate the decimal format as few times as possible.
    // That is because creating or changing a DecimalFormat object is very CPU
    // hungry.
    //
    if (decimalFormat == null || decimalFormatChanged) {
      decimalFormat = (DecimalFormat) NumberFormat.getInstance();
      decimalFormat.setParseBigDecimal(useBigDecimal);
      DecimalFormatSymbols decimalFormatSymbols = decimalFormat.getDecimalFormatSymbols();

      // Set the Rounding mode

      if (roundingType != null) {
        switch (roundingType) {
          case "unnecessary":
            decimalFormat.setRoundingMode(RoundingMode.UNNECESSARY);
            break;
          case "ceiling":
            decimalFormat.setRoundingMode(RoundingMode.CEILING);
            break;
          case "down":
            decimalFormat.setRoundingMode(RoundingMode.DOWN);
            break;
          case "floor":
            decimalFormat.setRoundingMode(RoundingMode.FLOOR);
            break;
          case "half_down":
            decimalFormat.setRoundingMode(RoundingMode.HALF_DOWN);
            break;
          case "half_even":
            decimalFormat.setRoundingMode(RoundingMode.HALF_EVEN);
            break;
          case "half_up":
            decimalFormat.setRoundingMode(RoundingMode.HALF_UP);
            break;
          case "up":
            decimalFormat.setRoundingMode(RoundingMode.UP);
            break;
          default:
            decimalFormat.setRoundingMode(RoundingMode.HALF_EVEN);
            break;
        }
      }

      if (!Utils.isEmpty(currencySymbol)) {
        decimalFormatSymbols.setCurrencySymbol(currencySymbol);
      }
      if (!Utils.isEmpty(groupingSymbol)) {
        decimalFormatSymbols.setGroupingSeparator(groupingSymbol.charAt(0));
      }
      if (!Utils.isEmpty(decimalSymbol)) {
        decimalFormatSymbols.setDecimalSeparator(decimalSymbol.charAt(0));
      }
      decimalFormat.setDecimalFormatSymbols(decimalFormatSymbols);

      String decimalPattern = getMask(getType());
      if (!Utils.isEmpty(decimalPattern)) {
        decimalFormat.applyPattern(decimalPattern);
      }

      decimalFormatChanged = false;
    }

    return decimalFormat;
  }

  @Override
  @JsonIgnore
  public String getFormatMask() {
    return getMask(getType());
  }

  String getMask(int type) {
    if (!Utils.isEmpty(this.conversionMask)) {
      return this.conversionMask;
    }

    boolean fromString = isString();
    return switch (type) {
      case TYPE_INTEGER -> fromString ? DEFAULT_INTEGER_PARSE_MASK : getIntegerFormatMask();
      case TYPE_NUMBER -> fromString ? DEFAULT_NUMBER_PARSE_MASK : getNumberFormatMask();
      case TYPE_BIGNUMBER -> fromString ? DEFAULT_BIGNUMBER_PARSE_MASK : getBigNumberFormatMask();
      case TYPE_DATE -> fromString ? DEFAULT_DATE_PARSE_MASK : getDateFormatMask();
      case TYPE_TIMESTAMP -> fromString ? DEFAULT_TIMESTAMP_PARSE_MASK : getTimestampFormatMask();
      default -> null;
    };
  }

  String getNumberFormatMask() {
    String numberMask = this.conversionMask;

    if (Utils.isEmpty(numberMask)) {
      if (this.isLengthInvalidOrZero()) {
        numberMask = DEFAULT_NUMBER_FORMAT_MASK;
      } else {
        numberMask = this.buildNumberPattern();
      }
    }

    return numberMask;
  }

  String getIntegerFormatMask() {
    String integerMask = this.conversionMask;

    if (Utils.isEmpty(integerMask)) {
      if (this.isLengthInvalidOrZero()) {
        integerMask = DEFAULT_INTEGER_FORMAT_MASK;
        // as
        // before
        // version
        // 3.0
      } else {
        StringBuilder integerPattern = new StringBuilder();

        // First the format for positive integers...
        //
        integerPattern.append(" ");
        for (int i = 0; i < getLength(); i++) {
          integerPattern.append('0'); // all zeroes.
        }
        integerPattern.append(";");

        // Then the format for the negative numbers...
        //
        integerPattern.append("-");
        for (int i = 0; i < getLength(); i++) {
          integerPattern.append('0'); // all zeroes.
        }

        integerMask = integerPattern.toString();
      }
    }

    return integerMask;
  }

  String getBigNumberFormatMask() {
    String bigNumberMask = this.conversionMask;

    if (Utils.isEmpty(bigNumberMask)) {
      if (this.isLengthInvalidOrZero()) {
        bigNumberMask = DEFAULT_BIG_NUMBER_FORMAT_MASK;
      } else {
        bigNumberMask = this.buildNumberPattern();
      }
    }

    return bigNumberMask;
  }

  String getDateFormatMask() {
    String mask = this.conversionMask;
    if (Utils.isEmpty(mask)) {
      mask = DEFAULT_DATE_FORMAT_MASK;
    }

    return mask;
  }

  String getTimestampFormatMask() {
    String mask = conversionMask;
    if (Utils.isEmpty(mask)) {
      mask = DEFAULT_TIMESTAMP_FORMAT_MASK;
    }

    return mask;
  }

  private String buildNumberPattern() {
    StringBuilder numberPattern = new StringBuilder();

    // First do the format for positive numbers...
    //
    numberPattern.append(' '); // to compensate for minus sign.
    if (precision < 0) {
      // Default: two decimals
      for (int i = 0; i < length; i++) {
        numberPattern.append('0');
      }
      numberPattern.append(".00"); // for the .00
    } else {
      // Floating point format 00001234,56 --> (12,2)
      for (int i = 0; i <= length; i++) {
        numberPattern.append('0'); // all zeroes.
      }
      int pos = length - precision + 1;
      if (pos >= 0 && pos < numberPattern.length()) {
        numberPattern.setCharAt(length - precision + 1, '.'); // one
        // 'comma'
      }
    }

    // Now do the format for negative numbers...
    //
    StringBuilder negativePattern = new StringBuilder(numberPattern);
    negativePattern.setCharAt(0, '-');

    numberPattern.append(";");
    numberPattern.append(negativePattern);

    // Return the pattern...
    //
    return numberPattern.toString();
  }

  protected synchronized String convertIntegerToString(Long integer) throws HopValueException {
    if (integer == null) {
      if (!outputPaddingEnabled || length < 1) {
        return null;
      } else {
        // Return strings padded to the specified length...
        // This is done for backward compatibility with 2.5.x
        // We just optimized this a bit...
        //
        String[] emptyPaddedStrings = Const.getEmptyPaddedStrings();
        if (length < emptyPaddedStrings.length) {
          return emptyPaddedStrings[length];
        } else {
          return Const.rightPad("", length);
        }
      }
    }

    try {
      return getDecimalFormat(false).format(integer);
    } catch (Exception e) {
      throw new HopValueException(this + " : couldn't convert Long to String ", e);
    }
  }

  protected synchronized String convertIntegerToCompatibleString(Long integer) {
    if (integer == null) {
      return null;
    }
    return Long.toString(integer);
  }

  protected synchronized Long convertStringToInteger(String string) throws HopValueException {
    string = Const.trimToType(string, getTrimType()); // see if trimming needs
    // to be performed before
    // conversion

    if (Utils.isEmpty(string)) {
      return null;
    }

    try {
      return parseStringAsNumber(string, getDecimalFormat(false)).longValue();
    } catch (Exception e) {
      throw new HopValueException(this + " : couldn't convert String to Integer", e);
    }
  }

  protected synchronized String convertBigNumberToString(BigDecimal number)
      throws HopValueException {
    if (number == null) {
      return null;
    }

    try {
      return getDecimalFormat(bigNumberFormatting).format(number);
    } catch (Exception e) {
      throw new HopValueException(this + " : couldn't convert BigNumber to String ", e);
    }
  }

  /**
   * Converts a double into a BigDecimal that does not carry a negative scale.
   *
   * <p>{@link BigDecimal#valueOf(double)} is built from {@link Double#toString(double)}, which
   * switches to scientific notation from 10<sup>7</sup> onwards. The resulting string "5.54874E7"
   * parses into an unscaled value of 554874 with a scale of -2, and it is that negative scale which
   * makes {@link BigDecimal#toString()} render the value as "5.54874E+7" again. Every consumer that
   * serializes the value through toString() - JDBC drivers that inline statement parameters, {@link
   * #writeBigNumber(java.io.DataOutputStream, BigDecimal)} and {@link #getDataXml(Object)} - then
   * emits scientific notation for a value that started out as plain digits.
   *
   * <p>Rescaling to zero is exact whenever the scale is negative, so the numeric value is left
   * untouched and no rounding can occur.
   *
   * @param number the double to convert
   * @return the value as a BigDecimal, rescaled to zero when the scale would be negative
   */
  protected static BigDecimal convertDoubleToBigNumber(double number) {
    BigDecimal bigDecimal = BigDecimal.valueOf(number);
    return bigDecimal.scale() < 0 ? bigDecimal.setScale(0) : bigDecimal;
  }

  protected synchronized BigDecimal convertStringToBigNumber(String string)
      throws HopValueException {
    string = Const.trimToType(string, getTrimType()); // see if trimming needs
    // to be performed before
    // conversion

    if (Utils.isEmpty(string)) {
      return null;
    }

    try {
      Number number = parseStringAsNumber(string, getDecimalFormat(bigNumberFormatting));

      // Cannot simply cast a number to a BigDecimal,
      //            If the Number is not a BigDecimal.
      //
      if (number instanceof Double) {
        return convertDoubleToBigNumber(number.doubleValue());
      } else if (number instanceof Long) {
        return BigDecimal.valueOf(number.longValue());
      }
      return (BigDecimal) number;

    } catch (Exception e) {
      try {
        return new BigDecimal(string);
      } catch (NumberFormatException ex) {
        throw new HopValueException(
            this + " : couldn't convert string value '" + string + "' to a big number.", ex);
      }
    }
  }

  // BOOLEAN + STRING

  /**
   * A Boolean format mask holds the text for true and the text for false, separated by a single
   * slash, for example {@code true/false}, {@code Y/N} or {@code 1/0}. Spaces around either text
   * are not part of it: {@code Ja / Nein} is {@code Ja} and {@code Nein}.
   *
   * <p>A mask with no slash, or with more than one (a date mask like {@code yyyy/MM/dd}), is not a
   * Boolean mask. Neither is one with an empty side, or with the same text on both sides ignoring
   * case: reading ignores case, so {@code Yes/yes} could not tell the two apart.
   *
   * @param mask the conversion mask
   * @return the text for true and the text for false, or null when the mask is not a Boolean mask
   */
  static String[] getBooleanMaskTexts(String mask) {
    if (mask == null) {
      return null;
    }
    int slash = mask.indexOf('/');
    if (slash < 0 || mask.indexOf('/', slash + 1) >= 0) {
      return null;
    }
    String trueText = mask.substring(0, slash).trim();
    String falseText = mask.substring(slash + 1).trim();
    if (trueText.isEmpty() || falseText.isEmpty() || trueText.equalsIgnoreCase(falseText)) {
      return null;
    }
    return new String[] {trueText, falseText};
  }

  protected String convertBooleanToString(Boolean bool) {
    if (bool == null) {
      return null;
    }
    String[] texts = getBooleanMaskTexts(conversionMask);
    if (texts != null) {
      return bool ? texts[0] : texts[1];
    }
    // Without a mask the length decides, a legacy rule kept for compatibility
    //
    if (length >= 3) {
      return bool ? "true" : CONST_FALSE;
    } else {
      return bool ? "Y" : "N";
    }
  }

  @Nullable
  public static Boolean convertStringToBoolean(String string) {
    if (Utils.isEmpty(string)) {
      return null;
    }
    return "Y".equalsIgnoreCase(string)
        || "TRUE".equalsIgnoreCase(string)
        || "YES".equalsIgnoreCase(string)
        || "1".equals(string);
  }

  /**
   * Converts a String to a Boolean, first matching the true and false text of a Boolean conversion
   * mask (ignoring case and surrounding spaces). Text that matches neither falls back to {@link
   * #convertStringToBoolean(String)}.
   *
   * <p>The mask is this value's own or, when that is not a Boolean mask, the one of its conversion
   * metadata: converting typed text to a Boolean value goes through a String value whose conversion
   * metadata is the Boolean, the way a date pattern is found for dates.
   *
   * @param string the string to convert
   * @return the Boolean, or null for an empty string
   */
  protected Boolean convertMaskedStringToBoolean(String string) {
    if (Utils.isEmpty(string)) {
      return null;
    }
    String[] texts = getBooleanMaskTexts(conversionMask);
    if (texts == null && conversionMetadata != null) {
      texts = getBooleanMaskTexts(conversionMetadata.getConversionMask());
    }
    if (texts != null) {
      String text = string.trim();
      if (text.equalsIgnoreCase(texts[0])) {
        return true;
      }
      if (text.equalsIgnoreCase(texts[1])) {
        return false;
      }
    }
    return convertStringToBoolean(string);
  }

  // BOOLEAN + NUMBER

  protected Double convertBooleanToNumber(Boolean bool) {
    if (bool == null) {
      return null;
    }
    return bool ? 1.0 : 0.0;
  }

  @Nullable
  protected Boolean convertNumberToBoolean(Double number) {
    if (number == null) {
      return null;
    }
    return number.intValue() != 0;
  }

  // BOOLEAN + INTEGER

  protected Long convertBooleanToInteger(Boolean bool) {
    if (bool == null) {
      return null;
    }
    return bool ? 1L : 0L;
  }

  @Nullable
  protected Boolean convertIntegerToBoolean(Long number) {
    if (number == null) {
      return null;
    }
    return number != 0;
  }

  // BOOLEAN + BIGNUMBER

  protected BigDecimal convertBooleanToBigNumber(Boolean bool) {
    if (bool == null) {
      return null;
    }
    return bool ? BigDecimal.ONE : BigDecimal.ZERO;
  }

  @Nullable
  public Boolean convertBigNumberToBoolean(BigDecimal number) {
    if (number == null) {
      return null;
    }
    return number.signum() != 0;
  }

  /**
   * Converts a byte[] stored in a binary string storage type into a String;
   *
   * @param binary the binary string
   * @return the String in the correct encoding.
   * @throws HopValueException
   */
  protected String convertBinaryStringToString(byte[] binary) throws HopValueException {
    //noinspection deprecation
    return convertBinaryStringToString(binary, emptyStringAndNullAreDifferent);
  }

  /**
   * @deprecated Do not use this method directly! It is for tests!
   */
  @Deprecated(since = "1.0")
  String convertBinaryStringToString(byte[] binary, boolean emptyStringDiffersFromNull)
      throws HopValueException {
    // OK, so we have an internal representation of the original object, read
    // from file.
    // Before we release it back, we have to see if we don't have to do a
    // String-<type>-String
    // conversion with different masks.
    // This obviously only applies to numeric data and dates.
    // We verify if this is true or false in advance for performance reasons
    //
    if (binary == null || binary.length == 0) {
      return (emptyStringDiffersFromNull && binary != null) ? "" : null;
    }

    String encoding;
    if (identicalFormat) {
      encoding = getStringEncoding();
    } else {
      encoding = storageMetadata.getStringEncoding();
    }

    if (Utils.isEmpty(encoding)) {
      return new String(binary);
    } else {
      try {
        return new String(binary, encoding);
      } catch (UnsupportedEncodingException e) {
        throw new HopValueException(
            this
                + " : couldn't convert binary value to String with specified string encoding ["
                + stringEncoding
                + "]",
            e);
      }
    }
  }

  /**
   * Converts the specified data object to the normal storage type.
   *
   * @param object the data object to convert
   * @return the data in a normal storage type
   * @throws HopValueException In case there is a data conversion error.
   */
  @Override
  public Object convertToNormalStorageType(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }

    return switch (storageType) {
      case STORAGE_TYPE_NORMAL -> object;
      case STORAGE_TYPE_BINARY_STRING -> convertBinaryStringToNativeType((byte[]) object);
      case STORAGE_TYPE_INDEXED -> index[(Integer) object];
      default ->
          throw new HopValueException(
              toStringMeta()
                  + " : Unknown storage type ["
                  + getStorageTypeDesc(storageType)
                  + "] while converting to normal storage type");
    };
  }

  /**
   * Converts the specified data object to the binary string storage type.
   *
   * @param object the data object to convert
   * @return the data in a binary string storage type
   * @throws HopValueException In case there is a data conversion error.
   */
  @Override
  public Object convertToBinaryStringStorageType(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }

    return switch (storageType) {
      case STORAGE_TYPE_NORMAL -> convertNormalStorageTypeToBinaryString(object);
      case STORAGE_TYPE_BINARY_STRING -> object;
      case STORAGE_TYPE_INDEXED -> convertNormalStorageTypeToBinaryString(index[(Integer) object]);
      default ->
          throw new HopValueException(
              toStringMeta()
                  + " : Unknown storage type ["
                  + getStorageTypeDesc(storageType)
                  + "] while converting to normal storage type");
    };
  }

  /**
   * Convert the binary data to the actual data type.<br>
   * - byte[] --> Long (Integer) - byte[] --> Double (Number) - byte[] --> BigDecimal (BigNumber) -
   * byte[] --> Date (Date) - byte[] --> Boolean (Boolean) - byte[] --> byte[] (Binary)
   *
   * @param binary
   * @return
   * @throws HopValueException
   */
  @Override
  public Object convertBinaryStringToNativeType(byte[] binary) throws HopValueException {
    if (binary == null) {
      return null;
    }

    numberOfBinaryStringConversions++;

    // OK, so we have an internal representation of the original object, read
    // from file.
    // First we decode it in the correct encoding
    //
    String string = convertBinaryStringToString(binary);

    // In this method we always must convert the data.
    // We use the storageMetadata object to convert the binary string object.
    //
    // --> Convert from the String format to the current data type...
    //
    return convertData(storageMetadata, string);
  }

  @Override
  public Object convertNormalStorageTypeToBinaryString(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }

    String string = getString(object);

    return convertStringToBinaryString(string);
  }

  protected byte[] convertStringToBinaryString(String string) throws HopValueException {
    if (string == null) {
      return null;
    }

    if (Utils.isEmpty(stringEncoding)) {
      return string.getBytes();
    } else {
      try {
        return string.getBytes(stringEncoding);
      } catch (UnsupportedEncodingException e) {
        throw new HopValueException(
            this
                + " : couldn't convert String to Binary with specified string encoding ["
                + stringEncoding
                + "]",
            e);
      }
    }
  }

  /**
   * Clones the data. Normally, we don't have to do anything here, but just for arguments and
   * safety, we do a little extra work in case of binary blobs and Date objects. We should write a
   * programmers manual later on to specify in all clarity that "we always overwrite/replace values
   * in the Object[] data rows, we never modify them" .
   *
   * @return a cloned data object if needed
   */
  @Override
  public Object cloneValueData(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }

    if (storageType == STORAGE_TYPE_NORMAL) {
      switch (getType()) {
        case IValueMeta.TYPE_STRING,
        IValueMeta.TYPE_NUMBER,
        IValueMeta.TYPE_INTEGER,
        IValueMeta.TYPE_BOOLEAN,
        IValueMeta.TYPE_BIGNUMBER:
          // primitive data types: we can only
          // overwrite these, not change them
          return object;

        case IValueMeta.TYPE_DATE:
          return new Date(((Date) object).getTime()); // just to make sure: very
        // inexpensive too.

        case IValueMeta.TYPE_BINARY:
          byte[] originByte = (byte[]) object;
          byte[] target = new byte[originByte.length];
          System.arraycopy(originByte, 0, target, 0, originByte.length);
          return target;

        case IValueMeta.TYPE_SERIALIZABLE:
          // Let's not create a copy but simply return the same value.
          //
          return object;

        default:
          throw new HopValueException(this + ": unable to make copy of value type: " + getType());
      }
    } else {

      return object;
    }
  }

  @Override
  public String getCompatibleString(Object object) throws HopValueException {
    try {
      String string;

      switch (type) {
        case TYPE_DATE:
          switch (storageType) {
            case STORAGE_TYPE_NORMAL:
              string = convertDateToCompatibleString((Date) object);
              break;
            case STORAGE_TYPE_BINARY_STRING:
              string =
                  convertDateToCompatibleString(
                      (Date) convertBinaryStringToNativeType((byte[]) object));
              break;
            case STORAGE_TYPE_INDEXED:
              if (object == null) {
                string = null;
              } else {
                string = convertDateToCompatibleString((Date) index[(Integer) object]);
              }
              break;
            default:
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
          }
          break;

        case TYPE_NUMBER:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertNumberToCompatibleString((Double) object);
                case STORAGE_TYPE_BINARY_STRING ->
                    convertNumberToCompatibleString(
                        (Double) convertBinaryStringToNativeType((byte[]) object));
                case STORAGE_TYPE_INDEXED ->
                    object == null
                        ? null
                        : convertNumberToCompatibleString((Double) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_INTEGER:
          switch (storageType) {
            case STORAGE_TYPE_NORMAL:
              string = convertIntegerToCompatibleString((Long) object);
              break;
            case STORAGE_TYPE_BINARY_STRING:
              try {
                string =
                    convertIntegerToCompatibleString(
                        (Long) convertBinaryStringToNativeType((byte[]) object));
              } catch (ClassCastException e) {
                string = convertIntegerToCompatibleString((Long) object);
              }
              break;
            case STORAGE_TYPE_INDEXED:
              string =
                  object == null
                      ? null
                      : convertIntegerToCompatibleString((Long) index[(Integer) object]);
              break;
            default:
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
          }
          break;

        default:
          return getString(object);
      }

      return string;
    } catch (ClassCastException e) {
      throw new HopValueException(
          this
              + MSG_DATA_TYPE_ERROR
              + object.getClass().getName()
              + MSG_OBJECT
              + object
              + MSG_DOES_NOT_CORRESPOND
              + toStringMeta()
              + "]");
    }
  }

  @Override
  public String getString(Object object) throws HopValueException {
    try {
      String string;

      switch (type) {
        case TYPE_STRING:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> object == null ? null : object.toString();
                case STORAGE_TYPE_BINARY_STRING ->
                    (String) convertBinaryStringToNativeType((byte[]) object);
                case STORAGE_TYPE_INDEXED ->
                    object == null ? null : (String) index[(Integer) object];
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          if (string != null) {
            string = trim(string);
          }
          break;

        case TYPE_DATE:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertDateToString((Date) object);
                case STORAGE_TYPE_BINARY_STRING ->
                    convertDateToString((Date) convertBinaryStringToNativeType((byte[]) object));
                case STORAGE_TYPE_INDEXED ->
                    object == null ? null : convertDateToString((Date) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_NUMBER:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertNumberToString((Double) object);
                case STORAGE_TYPE_BINARY_STRING ->
                    convertNumberToString(
                        (Double) convertBinaryStringToNativeType((byte[]) object));
                case STORAGE_TYPE_INDEXED ->
                    object == null ? null : convertNumberToString((Double) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_INTEGER:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertIntegerToString((Long) object);
                case STORAGE_TYPE_BINARY_STRING ->
                    convertIntegerToString((Long) convertBinaryStringToNativeType((byte[]) object));
                case STORAGE_TYPE_INDEXED ->
                    object == null ? null : convertIntegerToString((Long) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_BIGNUMBER:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertBigNumberToString((BigDecimal) object);
                case STORAGE_TYPE_BINARY_STRING ->
                    convertBigNumberToString(
                        (BigDecimal) convertBinaryStringToNativeType((byte[]) object));
                case STORAGE_TYPE_INDEXED ->
                    object == null
                        ? null
                        : convertBigNumberToString((BigDecimal) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_BOOLEAN:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertBooleanToString((Boolean) object);
                case STORAGE_TYPE_BINARY_STRING ->
                    convertBooleanToString(
                        (Boolean) convertBinaryStringToNativeType((byte[]) object));
                case STORAGE_TYPE_INDEXED ->
                    object == null
                        ? null
                        : convertBooleanToString((Boolean) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_BINARY:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL -> convertBinaryStringToString((byte[]) object);
                case STORAGE_TYPE_BINARY_STRING -> convertBinaryStringToString((byte[]) object);
                case STORAGE_TYPE_INDEXED ->
                    object == null
                        ? null
                        : convertBinaryStringToString((byte[]) index[(Integer) object]);
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        case TYPE_SERIALIZABLE:
          string =
              switch (storageType) {
                case STORAGE_TYPE_NORMAL ->
                    object == null ? null : object.toString(); // just go for the default toString()
                case STORAGE_TYPE_BINARY_STRING -> convertBinaryStringToString((byte[]) object);
                case STORAGE_TYPE_INDEXED ->
                    object == null
                        ? null
                        : index[(Integer) object].toString(); // just go for the default toString()
                default ->
                    throw new HopValueException(
                        this
                            + MSG_UNKNOWN_STORAGE_TYPE
                            + getStorageTypeDesc(storageType)
                            + MSG_SPECIFIED);
              };
          break;

        default:
          throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
      }

      if (isOutputPaddingEnabled() && getLength() > 0) {
        string = ValueDataUtil.rightPad(string, getLength());
      }

      return string;
    } catch (ClassCastException e) {
      throw new HopValueException(
          this
              + MSG_DATA_TYPE_ERROR
              + object.getClass().getName()
              + MSG_OBJECT
              + object
              + MSG_DOES_NOT_CORRESPOND
              + toStringMeta()
              + "]");
    }
  }

  @Override
  public JsonNode getJson(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }

    switch (type) {
      case TYPE_JSON:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> (JsonNode) object;
          case STORAGE_TYPE_BINARY_STRING ->
              convertStringToJson(convertBinaryStringToString((byte[]) object));
          case STORAGE_TYPE_INDEXED -> (JsonNode) index[((Integer) object)];
          default ->
              throw new HopValueException(
                  toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
        };
      case TYPE_STRING:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertStringToJson((String) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertStringToJson((String) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertStringToJson((String) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
        };
      case TYPE_NUMBER:
        Double number =
            switch (storageType) {
              case STORAGE_TYPE_NORMAL -> (Double) object;
              case STORAGE_TYPE_BINARY_STRING ->
                  convertStringToNumber(convertBinaryStringToString((byte[]) object));
              case STORAGE_TYPE_INDEXED -> (Double) index[(Integer) object];
              default ->
                  throw new HopValueException(
                      toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
            };
        return new DoubleNode(number);

      case TYPE_INTEGER:
        Long integer =
            switch (storageType) {
              case STORAGE_TYPE_NORMAL -> (Long) object;
              case STORAGE_TYPE_BINARY_STRING ->
                  (Long) convertBinaryStringToNativeType((byte[]) object);
              case STORAGE_TYPE_INDEXED -> (Long) index[(Integer) object];
              default ->
                  throw new HopValueException(
                      toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
            };
        return new LongNode(integer);

      case TYPE_BIGNUMBER:
        BigDecimal bigDecimal =
            switch (storageType) {
              case STORAGE_TYPE_NORMAL -> (BigDecimal) object;
              case STORAGE_TYPE_BINARY_STRING ->
                  (BigDecimal) convertBinaryStringToNativeType((byte[]) object);
              case STORAGE_TYPE_INDEXED -> (BigDecimal) index[(Integer) object];
              default ->
                  throw new HopValueException(
                      toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
            };
        return new DecimalNode(bigDecimal);

      case TYPE_BOOLEAN:
        boolean bool =
            switch (storageType) {
              case STORAGE_TYPE_NORMAL -> (Boolean) object;
              case STORAGE_TYPE_BINARY_STRING ->
                  (Boolean) convertBinaryStringToNativeType((byte[]) object);
              case STORAGE_TYPE_INDEXED -> (Boolean) index[(Integer) object];
              default ->
                  throw new HopValueException(
                      toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
            };
        return BooleanNode.valueOf(bool);

      case TYPE_DATE:
        throw new HopValueException(
            toString() + " : I don't know how to convert a date to a JSON object.");
      case TYPE_TIMESTAMP:
        throw new HopValueException(
            toString() + " : I don't know how to convert a timestamp to a JSON object.");
      case TYPE_BINARY:
        throw new HopValueException(
            toString() + " : I don't know how to convert a binary value to JSON object.");
      case TYPE_SERIALIZABLE:
        throw new HopValueException(
            toString() + " : I don't know how to convert a serializable value to JSON object.");

      default:
        throw new HopValueException(toString() + MSG_UNKNOWN_TYPE + type + MSG_SPECIFIED);
    }
  }

  protected String trim(String string) {
    switch (getTrimType()) {
      case TRIM_TYPE_NONE:
        break;
      case TRIM_TYPE_RIGHT:
        string = Const.rtrim(string);
        break;
      case TRIM_TYPE_LEFT:
        string = Const.ltrim(string);
        break;
      case TRIM_TYPE_BOTH:
        string = Const.trim(string);
        break;
      default:
        break;
    }
    return string;
  }

  @Override
  public Double getNumber(Object object) throws HopValueException {
    try {
      if (isNull(object)) {
        return null;
      }
      switch (type) {
        case TYPE_NUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> (Double) object;
            case STORAGE_TYPE_BINARY_STRING ->
                (Double) convertBinaryStringToNativeType((byte[]) object);
            case STORAGE_TYPE_INDEXED -> (Double) index[(Integer) object];
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_STRING:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertStringToNumber((String) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertStringToNumber((String) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> convertStringToNumber((String) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_DATE:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertDateToNumber((Date) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertDateToNumber((Date) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> (double) ((Date) index[(Integer) object]).getTime();
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_INTEGER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> ((Long) object).doubleValue();
            case STORAGE_TYPE_BINARY_STRING ->
                ((Long) convertBinaryStringToNativeType((byte[]) object)).doubleValue();
            case STORAGE_TYPE_INDEXED -> ((Long) index[(Integer) object]).doubleValue();
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BIGNUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> ((BigDecimal) object).doubleValue();
            case STORAGE_TYPE_BINARY_STRING ->
                ((BigDecimal) convertBinaryStringToNativeType((byte[]) object)).doubleValue();
            case STORAGE_TYPE_INDEXED -> ((BigDecimal) index[(Integer) object]).doubleValue();
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BOOLEAN:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertBooleanToNumber((Boolean) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertBooleanToNumber((Boolean) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> convertBooleanToNumber((Boolean) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BINARY:
          throw new HopValueException(
              this + " : I don't know how to convert binary values to numbers.");
        case TYPE_SERIALIZABLE:
          throw new HopValueException(
              this + " : I don't know how to convert serializable values to numbers.");
        default:
          throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
      }
    } catch (Exception e) {
      throw new HopValueException(CONST_UNEXPECTED_CONVERSION + this + "] to a Number", e);
    }
  }

  @Override
  public Long getInteger(Object object) throws HopValueException {
    try {
      if (isNull(object)) {
        return null;
      }
      switch (type) {
        case TYPE_INTEGER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> (Long) object;
            case STORAGE_TYPE_BINARY_STRING ->
                (Long) convertBinaryStringToNativeType((byte[]) object);
            case STORAGE_TYPE_INDEXED -> (Long) index[(Integer) object];
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_STRING:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertStringToInteger((String) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertStringToInteger((String) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> convertStringToInteger((String) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_NUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> Math.round((Double) object);
            case STORAGE_TYPE_BINARY_STRING ->
                Math.round((Double) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> Math.round((Double) index[((Integer) object).intValue()]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_DATE:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertDateToInteger((Date) object);
            case STORAGE_TYPE_BINARY_STRING ->
                ((Date) convertBinaryStringToNativeType((byte[]) object)).getTime();
            case STORAGE_TYPE_INDEXED -> convertDateToInteger((Date) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BIGNUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> ((BigDecimal) object).longValue();
            case STORAGE_TYPE_BINARY_STRING ->
                ((BigDecimal) convertBinaryStringToNativeType((byte[]) object)).longValue();
            case STORAGE_TYPE_INDEXED -> ((BigDecimal) index[(Integer) object]).longValue();
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BOOLEAN:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertBooleanToInteger((Boolean) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertBooleanToInteger((Boolean) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> convertBooleanToInteger((Boolean) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BINARY:
          throw new HopValueException(
              this + " : I don't know how to convert binary values to integers.");
        case TYPE_SERIALIZABLE:
          throw new HopValueException(
              this + " : I don't know how to convert serializable values to integers.");
        default:
          throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
      }
    } catch (Exception e) {
      throw new HopValueException(CONST_UNEXPECTED_CONVERSION + this + "] to an Integer", e);
    }
  }

  @Override
  public BigDecimal getBigNumber(Object object) throws HopValueException {
    try {
      if (isNull(object)) {
        return null;
      }
      switch (type) {
        case TYPE_BIGNUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> (BigDecimal) object;
            case STORAGE_TYPE_BINARY_STRING ->
                (BigDecimal) convertBinaryStringToNativeType((byte[]) object);
            case STORAGE_TYPE_INDEXED -> (BigDecimal) index[(Integer) object];
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_STRING:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertStringToBigNumber((String) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertStringToBigNumber((String) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> convertStringToBigNumber((String) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_INTEGER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> BigDecimal.valueOf((Long) object);
            case STORAGE_TYPE_BINARY_STRING ->
                BigDecimal.valueOf((Long) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED ->
                BigDecimal.valueOf((Long) index[((Integer) object).intValue()]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_NUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertDoubleToBigNumber((Double) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertDoubleToBigNumber((Double) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED ->
                convertDoubleToBigNumber((Double) index[((Integer) object).intValue()]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_DATE:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertDateToBigNumber((Date) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertDateToBigNumber((Date) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED -> convertDateToBigNumber((Date) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BOOLEAN:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertBooleanToBigNumber((Boolean) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertBooleanToBigNumber(
                    (Boolean) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED ->
                convertBooleanToBigNumber((Boolean) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };
        case TYPE_BINARY:
          throw new HopValueException(
              this + " : I don't know how to convert binary values to BigDecimals.");
        case TYPE_SERIALIZABLE:
          throw new HopValueException(
              this + " : I don't know how to convert serializable values to BigDecimals.");
        default:
          throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
      }
    } catch (Exception e) {
      throw new HopValueException(CONST_UNEXPECTED_CONVERSION + this + "] to a BigNumber", e);
    }
  }

  @Nullable
  @Override
  public Boolean getBoolean(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }
    switch (type) {
      case TYPE_BOOLEAN:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> (Boolean) object;
          case STORAGE_TYPE_BINARY_STRING ->
              (Boolean) convertBinaryStringToNativeType((byte[]) object);
          case STORAGE_TYPE_INDEXED -> (Boolean) index[(Integer) object];
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_STRING:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertMaskedStringToBoolean(trim((String) object));
          case STORAGE_TYPE_BINARY_STRING ->
              convertMaskedStringToBoolean(
                  trim((String) convertBinaryStringToNativeType((byte[]) object)));
          case STORAGE_TYPE_INDEXED ->
              convertMaskedStringToBoolean(trim((String) index[(Integer) object]));
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_INTEGER:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertIntegerToBoolean((Long) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertIntegerToBoolean((Long) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertIntegerToBoolean((Long) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_NUMBER:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertNumberToBoolean((Double) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertNumberToBoolean((Double) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertNumberToBoolean((Double) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_BIGNUMBER:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertBigNumberToBoolean((BigDecimal) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertBigNumberToBoolean(
                  (BigDecimal) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED ->
              convertBigNumberToBoolean((BigDecimal) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_DATE:
        throw new HopValueException(
            this + " : I don't know how to convert date values to booleans.");
      case TYPE_BINARY:
        throw new HopValueException(
            this + " : I don't know how to convert binary values to booleans.");
      case TYPE_SERIALIZABLE:
        throw new HopValueException(
            this + " : I don't know how to convert serializable values to booleans.");
      default:
        throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
    }
  }

  @Override
  public Date getDate(Object object) throws HopValueException {
    if (isNull(object)) {
      return null;
    }
    switch (type) {
      case TYPE_DATE:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> (Date) object;
          case STORAGE_TYPE_BINARY_STRING ->
              (Date) convertBinaryStringToNativeType((byte[]) object);
          case STORAGE_TYPE_INDEXED -> (Date) index[(Integer) object];
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_STRING:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertStringToDate((String) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertStringToDate((String) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertStringToDate((String) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_NUMBER:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertNumberToDate((Double) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertNumberToDate((Double) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertNumberToDate((Double) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_INTEGER:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertIntegerToDate((Long) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertIntegerToDate((Long) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertIntegerToDate((Long) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_BIGNUMBER:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertBigNumberToDate((BigDecimal) object);
          case STORAGE_TYPE_BINARY_STRING ->
              convertBigNumberToDate((BigDecimal) convertBinaryStringToNativeType((byte[]) object));
          case STORAGE_TYPE_INDEXED -> convertBigNumberToDate((BigDecimal) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_BOOLEAN:
        throw new HopValueException(this + " : I don't know how to convert a boolean to a date.");
      case TYPE_BINARY:
        throw new HopValueException(
            this + " : I don't know how to convert a binary value to date.");
      case TYPE_SERIALIZABLE:
        throw new HopValueException(
            this + " : I don't know how to convert a serializable value to date.");

      default:
        throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
    }
  }

  @Override
  public byte[] getBinary(Object object) throws HopValueException {
    if (object == null) {
      return null;
    }
    switch (type) {
      case TYPE_BINARY:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> (byte[]) object;
          case STORAGE_TYPE_BINARY_STRING -> (byte[]) object;
          case STORAGE_TYPE_INDEXED -> (byte[]) index[(Integer) object];
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_DATE:
        throw new HopValueException(this + " : I don't know how to convert a date to binary.");
      case TYPE_STRING:
        return switch (storageType) {
          case STORAGE_TYPE_NORMAL -> convertStringToBinaryString((String) object);
          case STORAGE_TYPE_BINARY_STRING -> (byte[]) object;
          case STORAGE_TYPE_INDEXED ->
              convertStringToBinaryString((String) index[(Integer) object]);
          default ->
              throw new HopValueException(
                  this
                      + MSG_UNKNOWN_STORAGE_TYPE
                      + getStorageTypeDesc(storageType)
                      + MSG_SPECIFIED);
        };
      case TYPE_NUMBER:
        throw new HopValueException(this + " : I don't know how to convert a number to binary.");
      case TYPE_INTEGER:
        throw new HopValueException(this + " : I don't know how to convert an integer to binary.");
      case TYPE_BIGNUMBER:
        throw new HopValueException(this + " : I don't know how to convert a bignumber to binary.");
      case TYPE_BOOLEAN:
        throw new HopValueException(this + " : I don't know how to convert a boolean to binary.");
      case TYPE_SERIALIZABLE:
        throw new HopValueException(
            this + " : I don't know how to convert a serializable to binary.");

      default:
        throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
    }
  }

  @Override
  public byte[] getBinaryString(Object object) throws HopValueException {
    // If the input is a binary string, we should return the exact same binary
    // object IF
    // and only IF the formatting options for the storage metadata and this
    // object are the same.
    //
    if (isStorageBinaryString() && identicalFormat) {
      return (byte[]) object; // shortcut it directly for better performance.
    }

    try {
      if (object == null) {
        return null;
      }

      switch (type) {
        case TYPE_STRING:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertStringToBinaryString((String) object);
            case STORAGE_TYPE_BINARY_STRING ->
                convertStringToBinaryString(
                    (String) convertBinaryStringToNativeType((byte[]) object));
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString((String) index[(Integer) object]);
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_DATE:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL ->
                convertStringToBinaryString(convertDateToString((Date) object));
            case STORAGE_TYPE_BINARY_STRING -> {
              String string =
                  convertDateToString((Date) convertBinaryStringToNativeType((byte[]) object));
              yield convertStringToBinaryString(string);
            }
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(convertDateToString((Date) index[(Integer) object]));
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_NUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL ->
                convertStringToBinaryString(convertNumberToString((Double) object));
            case STORAGE_TYPE_BINARY_STRING -> {
              String string =
                  convertNumberToString((Double) convertBinaryStringToNativeType((byte[]) object));
              yield convertStringToBinaryString(string);
            }
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(
                    convertNumberToString((Double) index[(Integer) object]));
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_INTEGER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL ->
                convertStringToBinaryString(convertIntegerToString((Long) object));
            case STORAGE_TYPE_BINARY_STRING -> {
              String string =
                  convertIntegerToString((Long) convertBinaryStringToNativeType((byte[]) object));
              yield convertStringToBinaryString(string);
            }
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(convertIntegerToString((Long) index[(Integer) object]));
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_BIGNUMBER:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL ->
                convertStringToBinaryString(convertBigNumberToString((BigDecimal) object));
            case STORAGE_TYPE_BINARY_STRING -> {
              String string =
                  convertBigNumberToString(
                      (BigDecimal) convertBinaryStringToNativeType((byte[]) object));
              yield convertStringToBinaryString(string);
            }
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(
                    convertBigNumberToString((BigDecimal) index[(Integer) object]));
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_BOOLEAN:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL ->
                convertStringToBinaryString(convertBooleanToString((Boolean) object));
            case STORAGE_TYPE_BINARY_STRING -> {
              String string =
                  convertBooleanToString(
                      (Boolean) convertBinaryStringToNativeType((byte[]) object));
              yield convertStringToBinaryString(string);
            }
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(
                    convertBooleanToString((Boolean) index[(Integer) object]));
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_BINARY:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> (byte[]) object;
            case STORAGE_TYPE_BINARY_STRING -> (byte[]) object;
            case STORAGE_TYPE_INDEXED -> (byte[]) index[(Integer) object];
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        case TYPE_JSON:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertStringToBinaryString(getString(object));
            case STORAGE_TYPE_BINARY_STRING ->
                convertStringToBinaryString(
                    getString(convertStringToJson(convertBinaryStringToString((byte[]) object))));
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(
                    convertJsonToString((JsonNode) index[((Integer) object)]));
            default ->
                throw new HopValueException(
                    toString() + MSG_UNKNOWN_STORAGE_TYPE + storageType + MSG_SPECIFIED);
          };

        case TYPE_SERIALIZABLE:
          return switch (storageType) {
            case STORAGE_TYPE_NORMAL -> convertStringToBinaryString(object.toString());
            case STORAGE_TYPE_BINARY_STRING -> (byte[]) object;
            case STORAGE_TYPE_INDEXED ->
                convertStringToBinaryString(index[(Integer) object].toString());
            default ->
                throw new HopValueException(
                    this
                        + MSG_UNKNOWN_STORAGE_TYPE
                        + getStorageTypeDesc(storageType)
                        + MSG_SPECIFIED);
          };

        default:
          throw new HopValueException(this + MSG_UNKNOWN_TYPE + getTypeDesc(type) + MSG_SPECIFIED);
      }
    } catch (ClassCastException e) {
      throw new HopValueException(
          this
              + MSG_DATA_TYPE_ERROR
              + object.getClass().getName()
              + MSG_OBJECT
              + object
              + MSG_DOES_NOT_CORRESPOND
              + toStringMeta()
              + "]");
    }
  }

  /**
   * Checks whether or not the value is a String.
   *
   * @return true if the value is a String.
   */
  @Override
  @JsonIgnore
  public boolean isString() {
    return type == TYPE_STRING;
  }

  /**
   * Checks whether or not this value is a Date
   *
   * @return true if the value is a Date
   */
  @Override
  @JsonIgnore
  public boolean isDate() {
    return type == TYPE_DATE || type == TYPE_TIMESTAMP;
  }

  /**
   * Checks whether or not the value is a Big Number
   *
   * @return true is this value is a big number
   */
  @Override
  @JsonIgnore
  public boolean isBigNumber() {
    return type == TYPE_BIGNUMBER;
  }

  /**
   * Checks whether or not the value is a Number
   *
   * @return true is this value is a number
   */
  @Override
  @JsonIgnore
  public boolean isNumber() {
    return type == TYPE_NUMBER;
  }

  /**
   * Checks whether or not this value is a boolean
   *
   * @return true if this value has type boolean.
   */
  @Override
  @JsonIgnore
  public boolean isBoolean() {
    return type == TYPE_BOOLEAN;
  }

  @Override
  @JsonIgnore
  public boolean isJson() {
    return type == TYPE_JSON;
  }

  /**
   * Checks whether or not this value is of type Serializable
   *
   * @return true if this value has type Serializable
   */
  @Override
  @JsonIgnore
  public boolean isSerializableType() {
    return type == TYPE_SERIALIZABLE;
  }

  /**
   * Checks whether or not this value is of type Binary
   *
   * @return true if this value has type Binary
   */
  @Override
  @JsonIgnore
  public boolean isBinary() {
    return type == TYPE_BINARY;
  }

  /**
   * Checks whether or not this value is an Integer
   *
   * @return true if this value is an integer
   */
  @Override
  @JsonIgnore
  public boolean isInteger() {
    return type == TYPE_INTEGER;
  }

  /**
   * Checks whether or not this Value is Numeric A Value is numeric if it is either of type Number
   * or Integer
   *
   * @return true if the value is either of type Number or Integer
   */
  @Override
  @JsonIgnore
  public boolean isNumeric() {
    return isInteger() || isNumber() || isBigNumber();
  }

  /**
   * Checks whether or not the specified type is either Integer or Number
   *
   * @param t the type to check
   * @return true if the type is Integer or Number
   */
  @JsonIgnore
  public static final boolean isNumeric(int t) {
    return t == TYPE_INTEGER || t == TYPE_NUMBER || t == TYPE_BIGNUMBER;
  }

  @JsonIgnore
  public boolean isSortedAscending() {
    return !isSortedDescending();
  }

  /**
   * Return the type of a value in a textual form: "String", "Number", "Integer", "Boolean", "Date",
   * ...
   *
   * @return A String describing the type of value.
   */
  @Override
  @JsonIgnore
  public String getTypeDesc() {
    return getTypeDesc(type);
  }

  /**
   * Return the storage type of a value in a textual form: "normal", "binary-string", "indexes"
   *
   * @return A String describing the storage type of the value metadata
   */
  @JsonIgnore
  public String getStorageTypeDesc(int storageType) {
    return storageTypeCodes[storageType];
  }

  /**
   * Return the storage type of a value in a textual form: "normal", "binary-string", "indexes"
   *
   * @return A String describing the storage type of the value metadata
   */
  @JsonIgnore
  public String getStorageTypeDesc() {
    return storageTypeCodes[storageType];
  }

  @Override
  public String toString() {
    return name + " " + toStringMeta();
  }

  /**
   * a String text representation of this Value, optionally padded to the specified length
   *
   * @return a String text representation of this Value, optionally padded to the specified length
   */
  @Override
  public String toStringMeta() {
    // We (Sven Boden) did explicit performance testing for this
    // part. The original version used Strings instead of StringBuilders,
    // performance between the 2 does not differ that much. A few milliseconds
    // on 100000 iterations in the advantage of StringBuilders. The
    // lessened creation of objects may be worth it in the long run.
    StringBuilder retval = new StringBuilder(getTypeDesc());

    switch (getType()) {
      case TYPE_STRING:
        if (getLength() > 0) {
          retval.append('(').append(getLength()).append(')');
        }
        break;
      case TYPE_NUMBER, TYPE_BIGNUMBER:
        if (getLength() > 0) {
          retval.append('(').append(getLength());
          if (getPrecision() > 0) {
            retval.append(", ").append(getPrecision());
          }
          retval.append(')');
        }
        break;
      case TYPE_INTEGER:
        if (getLength() > 0) {
          retval.append('(').append(getLength()).append(')');
        }
        break;
      default:
        break;
    }

    if (!isStorageNormal()) {
      retval.append("<").append(getStorageTypeDesc(storageType)).append(">");
    }

    return retval.toString();
  }

  @Override
  public void writeData(DataOutputStream outputStream, Object object) throws HopFileException {
    try {
      // Is the value NULL?
      outputStream.writeBoolean(object == null);

      if (object != null) {
        // otherwise there is no point
        switch (storageType) {
          case STORAGE_TYPE_NORMAL:
            // Handle Content -- only when not NULL
            switch (getType()) {
              case TYPE_STRING:
                writeString(outputStream, (String) object);
                break;
              case TYPE_NUMBER:
                writeNumber(outputStream, (Double) object);
                break;
              case TYPE_INTEGER:
                writeInteger(outputStream, (Long) object);
                break;
              case TYPE_DATE:
                writeDate(outputStream, (Date) object);
                break;
              case TYPE_BIGNUMBER:
                writeBigNumber(outputStream, (BigDecimal) object);
                break;
              case TYPE_BOOLEAN:
                writeBoolean(outputStream, (Boolean) object);
                break;
              case TYPE_BINARY:
                writeBinary(outputStream, (byte[]) object);
                break;
              case TYPE_JSON:
                writeJson(outputStream, (JsonNode) object);
                break;
              case TYPE_INET:
                writeBinary(outputStream, ((InetAddress) object).getAddress());
                break;
              default:
                throw new HopFileException(this + " : Unable to serialize data type " + getType());
            }
            break;

          case STORAGE_TYPE_BINARY_STRING:
            // Handle binary string content -- only when not NULL
            // In this case, we opt not to convert anything at all for speed.
            // That way, we can save on CPU power.
            // Since the streams can be compressed, volume shouldn't be an issue
            // at all.
            //
            writeBinaryString(outputStream, (byte[]) object);
            break;

          case STORAGE_TYPE_INDEXED:
            writeInteger(outputStream, (Integer) object); // just an index
            break;

          default:
            throw new HopFileException(this + MSG_UNKNOWN_STORAGE_TYPE + getStorageType());
        }
      }
    } catch (ClassCastException e) {
      throw new HopRuntimeException(
          this
              + MSG_DATA_TYPE_ERROR
              + object.getClass().getName()
              + MSG_OBJECT
              + object
              + MSG_DOES_NOT_CORRESPOND
              + toStringMeta()
              + "]");
    } catch (IOException e) {
      throw new HopFileException(this + " : Unable to write value data to output stream", e);
    }
  }

  @Override
  public Object readData(DataInputStream inputStream)
      throws HopFileException, SocketTimeoutException {
    try {
      // Is the value NULL?
      if (inputStream.readBoolean()) {
        return null; // done
      }

      switch (storageType) {
        case STORAGE_TYPE_NORMAL:
          // Handle Content -- only when not NULL
          return switch (getType()) {
            case TYPE_STRING -> readString(inputStream);
            case TYPE_NUMBER -> readNumber(inputStream);
            case TYPE_INTEGER -> readInteger(inputStream);
            case TYPE_DATE -> readDate(inputStream);
            case TYPE_BIGNUMBER -> readBigNumber(inputStream);
            case TYPE_BOOLEAN -> readBoolean(inputStream);
            case TYPE_BINARY -> readBinary(inputStream);
            case TYPE_JSON -> readJson(inputStream);
            case TYPE_INET -> InetAddress.getByAddress(readBinary(inputStream));
            default ->
                throw new HopFileException(
                    this + " : Unable to de-serialize data of type " + getType());
          };

        case STORAGE_TYPE_BINARY_STRING:
          return readBinaryString(inputStream);

        case STORAGE_TYPE_INDEXED:
          return readSmallInteger(inputStream); // just an index: 4-bytes should
        // be enough.

        default:
          throw new HopFileException(this + MSG_UNKNOWN_STORAGE_TYPE + getStorageType());
      }
    } catch (EOFException e) {
      throw new HopEofException(e);
    } catch (SocketTimeoutException e) {
      throw e;
    } catch (IOException e) {
      throw new HopFileException(this + " : Unable to read value data from input stream", e);
    }
  }

  protected void writeString(DataOutputStream outputStream, String string) throws IOException {
    // Write the length and then the bytes
    if (string == null) {
      outputStream.writeInt(-1);
    } else {
      byte[] chars = string.getBytes(StandardCharsets.UTF_8);
      outputStream.writeInt(chars.length);
      outputStream.write(chars);
    }
  }

  protected void writeJson(DataOutputStream outputStream, JsonNode jsonNode) throws IOException {
    // Write the length and then the bytes
    if (jsonNode == null) {
      outputStream.writeInt(-1);
    } else {
      byte[] chars = JsonUtil.mapJsonToBytes(jsonNode);
      outputStream.writeInt(chars.length);
      outputStream.write(chars);
    }
  }

  protected void writeBinaryString(DataOutputStream outputStream, byte[] binaryString)
      throws IOException {
    // Write the length and then the bytes
    if (binaryString == null) {
      outputStream.writeInt(-1);
    } else {
      outputStream.writeInt(binaryString.length);
      outputStream.write(binaryString);
    }
  }

  protected String readString(DataInputStream inputStream) throws IOException {
    // Read the inputLength and then the bytes
    int inputLength = inputStream.readInt();
    if (inputLength < 0) {
      return null;
    }

    byte[] chars = new byte[inputLength];
    inputStream.readFully(chars);

    return new String(chars, StandardCharsets.UTF_8);
  }

  protected JsonNode readJson(DataInputStream inputStream) throws IOException {
    // Read the inputLength and then the bytes
    int inputLength = inputStream.readInt();
    if (inputLength < 0) {
      return null;
    }

    byte[] chars = new byte[inputLength];
    inputStream.readFully(chars);

    return JsonUtil.jsonMapper().readTree(chars, 0, inputLength);
  }

  protected byte[] readBinaryString(DataInputStream inputStream) throws IOException {
    // Read the length and then the bytes
    int inputLength = inputStream.readInt();
    if (inputLength < 0) {
      return null;
    }

    byte[] chars = new byte[inputLength];
    inputStream.readFully(chars);

    return chars;
  }

  protected void writeBigNumber(DataOutputStream outputStream, BigDecimal number)
      throws IOException {
    String string = number.toString();
    writeString(outputStream, string);
  }

  protected BigDecimal readBigNumber(DataInputStream inputStream) throws IOException {
    String string = readString(inputStream);
    return new BigDecimal(string);
  }

  protected void writeDate(DataOutputStream outputStream, Date date) throws IOException {
    outputStream.writeLong(date.getTime());
  }

  protected Date readDate(DataInputStream inputStream) throws IOException {
    long time = inputStream.readLong();
    return new Date(time);
  }

  protected void writeBoolean(DataOutputStream outputStream, Boolean bool) throws IOException {
    outputStream.writeBoolean(bool);
  }

  protected Boolean readBoolean(DataInputStream inputStream) throws IOException {
    return inputStream.readBoolean();
  }

  protected void writeNumber(DataOutputStream outputStream, Double number) throws IOException {
    outputStream.writeDouble(number);
  }

  protected Double readNumber(DataInputStream inputStream) throws IOException {
    return inputStream.readDouble();
  }

  protected void writeInteger(DataOutputStream outputStream, Long number) throws IOException {
    outputStream.writeLong(number);
  }

  protected Long readInteger(DataInputStream inputStream) throws IOException {
    return inputStream.readLong();
  }

  protected void writeInteger(DataOutputStream outputStream, Integer number) throws IOException {
    outputStream.writeInt(number);
  }

  protected Integer readSmallInteger(DataInputStream inputStream) throws IOException {
    return inputStream.readInt();
  }

  protected void writeBinary(DataOutputStream outputStream, byte[] binary) throws IOException {
    outputStream.writeInt(binary.length);
    outputStream.write(binary);
  }

  protected byte[] readBinary(DataInputStream inputStream) throws IOException {
    int size = inputStream.readInt();
    byte[] buffer = new byte[size];
    inputStream.readFully(buffer);

    return buffer;
  }

  @Override
  public void writeMeta(DataOutputStream outputStream) throws HopFileException {
    try {
      int type = getType();

      // Handle type
      outputStream.writeInt(type);

      // Handle storage type
      outputStream.writeInt(storageType);

      switch (storageType) {
        case STORAGE_TYPE_INDEXED:
          // Save the indexed strings...
          if (index == null) {
            outputStream.writeInt(-1); // null
          } else {
            outputStream.writeInt(index.length);
            for (Object o : index) {
              try {
                switch (type) {
                  case TYPE_STRING:
                    writeString(outputStream, (String) o);
                    break;
                  case TYPE_NUMBER:
                    writeNumber(outputStream, (Double) o);
                    break;
                  case TYPE_INTEGER:
                    writeInteger(outputStream, (Long) o);
                    break;
                  case TYPE_DATE:
                    writeDate(outputStream, (Date) o);
                    break;
                  case TYPE_BIGNUMBER:
                    writeBigNumber(outputStream, (BigDecimal) o);
                    break;
                  case TYPE_BOOLEAN:
                    writeBoolean(outputStream, (Boolean) o);
                    break;
                  case TYPE_BINARY:
                    writeBinary(outputStream, (byte[]) o);
                    break;
                  case TYPE_JSON:
                    writeJson(outputStream, (JsonNode) o);
                    break;
                  default:
                    throw new HopFileException(
                        this
                            + " : Unable to serialize indexe storage type for data type "
                            + getType());
                }
              } catch (ClassCastException e) {
                throw new HopRuntimeException(
                    this
                        + MSG_DATA_TYPE_ERROR
                        + o.getClass().getName()
                        + MSG_OBJECT
                        + o
                        + MSG_DOES_NOT_CORRESPOND
                        + toStringMeta()
                        + "]");
              }
            }
          }
          break;

        case STORAGE_TYPE_BINARY_STRING:
          // Save the storage meta data...
          //
          outputStream.writeBoolean(storageMetadata != null);

          if (storageMetadata != null) {
            storageMetadata.writeMeta(outputStream);
          }
          break;

        default:
          break;
      }

      // Handle name-length
      writeString(outputStream, name);

      // length & precision
      outputStream.writeInt(getLength());
      outputStream.writeInt(getPrecision());

      // Origin
      writeString(outputStream, origin);

      // Comments
      writeString(outputStream, comments);

      // formatting Mask, decimal, grouping, currency
      writeString(outputStream, conversionMask);
      writeString(outputStream, decimalSymbol);
      writeString(outputStream, groupingSymbol);
      writeString(outputStream, currencySymbol);
      outputStream.writeInt(trimType);

      // Case sensitivity of compare
      outputStream.writeBoolean(caseInsensitive);

      // Collator Locale
      writeString(outputStream, collatorLocale.toLanguageTag());

      // Collator Disabled of compare
      outputStream.writeBoolean(collatorDisabled);

      // Collator strength of compare
      outputStream.writeInt(collatorStrength);

      // Sorting information
      outputStream.writeBoolean(sortedDescending);

      // Padding information
      outputStream.writeBoolean(outputPaddingEnabled);

      // date format lenient?
      outputStream.writeBoolean(dateFormatLenient);

      // date format locale?
      writeString(outputStream, dateFormatLocale != null ? dateFormatLocale.toString() : null);

      // date time zone?
      writeString(outputStream, dateFormatTimeZone != null ? dateFormatTimeZone.getID() : null);

      // string to number conversion lenient?
      outputStream.writeBoolean(lenientStringToNumber);
    } catch (IOException e) {
      throw new HopFileException(this + " : Unable to write value metadata to output stream", e);
    }
  }

  /**
   * Load the attributes of this particular value meta object from the input stream. Loading the
   * type is not handled here, this should be read from the stream previously!
   *
   * @param inputStream the input stream to read from
   * @throws HopFileException In case there was a IO problem
   * @throws HopEofException If we reached the end of the stream
   */
  @Override
  public void readMetaData(DataInputStream inputStream) throws HopFileException {

    // Loading the type is not handled here, this should be read from the stream previously!
    //
    try {

      // Handle storage type
      storageType = inputStream.readInt();

      // Read the data in the index
      switch (storageType) {
        case STORAGE_TYPE_INDEXED:
          int indexSize = inputStream.readInt();
          if (indexSize < 0) {
            index = null;
          } else {
            index = new Object[indexSize];
            for (int i = 0; i < indexSize; i++) {
              switch (type) {
                case TYPE_STRING:
                  index[i] = readString(inputStream);
                  break;
                case TYPE_NUMBER:
                  index[i] = readNumber(inputStream);
                  break;
                case TYPE_INTEGER:
                  index[i] = readInteger(inputStream);
                  break;
                case TYPE_DATE:
                  index[i] = readDate(inputStream);
                  break;
                case TYPE_BIGNUMBER:
                  index[i] = readBigNumber(inputStream);
                  break;
                case TYPE_BOOLEAN:
                  index[i] = readBoolean(inputStream);
                  break;
                case TYPE_BINARY:
                  index[i] = readBinary(inputStream);
                  break;
                case TYPE_JSON:
                  index[i] = readJson(inputStream);
                  break;
                default:
                  throw new HopFileException(
                      this
                          + " : Unable to de-serialize indexed storage type for data type "
                          + getType());
              }
            }
          }
          break;

        case STORAGE_TYPE_BINARY_STRING:
          // In case we do have storage metadata defined, we read that back in as
          // well..
          if (inputStream.readBoolean()) {
            storageMetadata = new ValueMetaBase(inputStream);
          }
          break;

        default:
          break;
      }

      // name
      name = readString(inputStream);

      // length & precision
      length = inputStream.readInt();
      precision = inputStream.readInt();

      // Origin
      origin = readString(inputStream);

      // Comments
      comments = readString(inputStream);

      // formatting Mask, decimal, grouping, currency

      conversionMask = readString(inputStream);
      decimalSymbol = readString(inputStream);
      groupingSymbol = readString(inputStream);
      currencySymbol = readString(inputStream);
      trimType = inputStream.readInt();

      // Case sensitivity
      caseInsensitive = inputStream.readBoolean();

      // Collator locale
      setCollatorLocale(Locale.forLanguageTag(readString(inputStream)));

      // Collator disabled
      collatorDisabled = inputStream.readBoolean();

      // Collator strength
      collatorStrength = inputStream.readInt();

      // Sorting type
      sortedDescending = inputStream.readBoolean();

      // Output padding?
      outputPaddingEnabled = inputStream.readBoolean();

      // is date parsing lenient?
      //
      dateFormatLenient = inputStream.readBoolean();

      // What is the date format locale?
      //
      String strDateFormatLocale = readString(inputStream);
      if (Utils.isEmpty(strDateFormatLocale)) {
        dateFormatLocale = null;
      } else {
        dateFormatLocale = EnvUtil.createLocale(strDateFormatLocale);
      }

      // What is the time zone to use for date parsing?
      //
      String strTimeZone = readString(inputStream);
      if (Utils.isEmpty(strTimeZone)) {
        dateFormatTimeZone = TimeZone.getDefault();
      } else {
        dateFormatTimeZone = EnvUtil.createTimeZone(strTimeZone);
      }

      // is string to number parsing lenient?
      lenientStringToNumber = inputStream.readBoolean();
    } catch (EOFException e) {
      throw new HopEofException(e);
    } catch (IOException e) {
      throw new HopFileException(this + " : Unable to read value metadata from input stream", e);
    }
  }

  @Override
  @JsonIgnore
  public String getMetaXml() throws IOException {
    StringBuilder xml = new StringBuilder();

    xml.append(XmlHandler.openTag(XML_META_TAG));

    xml.append(XmlHandler.addTagValue("type", getTypeDesc()));
    xml.append(XmlHandler.addTagValue("storagetype", getStorageTypeCode(getStorageType())));

    switch (storageType) {
      case STORAGE_TYPE_INDEXED:
        xml.append(XmlHandler.openTag(CONST_INDEX));

        // Save the indexed strings...
        //
        if (index != null) {
          for (Object o : index) {
            try {
              switch (type) {
                case TYPE_STRING:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (String) o));
                  break;
                case TYPE_NUMBER:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (Double) o));
                  break;
                case TYPE_INTEGER:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (Long) o));
                  break;
                case TYPE_DATE:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (Date) o));
                  break;
                case TYPE_BIGNUMBER:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (BigDecimal) o));
                  break;
                case TYPE_BOOLEAN:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (Boolean) o));
                  break;
                case TYPE_BINARY:
                  xml.append(XmlHandler.addTagValue(CONST_VALUE, (byte[]) o));
                  break;
                default:
                  throw new IOException(
                      this
                          + " : Unable to serialize index storage type to XML for data type "
                          + getType());
              }
            } catch (ClassCastException e) {
              throw new HopRuntimeException(
                  this
                      + MSG_DATA_TYPE_ERROR
                      + o.getClass().getName()
                      + MSG_OBJECT
                      + o
                      + MSG_DOES_NOT_CORRESPOND
                      + toStringMeta()
                      + "]");
            }
          }
        }
        xml.append(XmlHandler.closeTag(CONST_INDEX));
        break;

      case STORAGE_TYPE_BINARY_STRING:
        // Save the storage meta data...
        //
        if (storageMetadata != null) {
          xml.append(XmlHandler.openTag(CONST_STORAGE_META));
          xml.append(storageMetadata.getMetaXml());
          xml.append(XmlHandler.closeTag(CONST_STORAGE_META));
        }
        break;

      default:
        break;
    }

    xml.append(XmlHandler.addTagValue("name", name));
    xml.append(XmlHandler.addTagValue(CONST_LENGTH, length));
    xml.append(XmlHandler.addTagValue(CONST_PRECISION, precision));
    xml.append(XmlHandler.addTagValue("origin", origin));
    xml.append(XmlHandler.addTagValue("comments", comments));
    xml.append(XmlHandler.addTagValue("conversion_Mask", conversionMask));
    xml.append(XmlHandler.addTagValue("decimal_symbol", decimalSymbol));
    xml.append(XmlHandler.addTagValue("grouping_symbol", groupingSymbol));
    xml.append(XmlHandler.addTagValue("currency_symbol", currencySymbol));
    xml.append(XmlHandler.addTagValue("trim_type", getTrimTypeCode(trimType)));
    xml.append(XmlHandler.addTagValue("case_insensitive", caseInsensitive));
    xml.append(XmlHandler.addTagValue("collator_disabled", collatorDisabled));
    xml.append(XmlHandler.addTagValue(CONST_COLLATOR_STRENGTH, collatorStrength));
    xml.append(XmlHandler.addTagValue("sort_descending", sortedDescending));
    xml.append(XmlHandler.addTagValue("output_padding", outputPaddingEnabled));
    xml.append(XmlHandler.addTagValue("date_format_lenient", dateFormatLenient));
    xml.append(
        XmlHandler.addTagValue(
            "date_format_locale", dateFormatLocale != null ? dateFormatLocale.toString() : null));
    xml.append(
        XmlHandler.addTagValue(
            "date_format_timezone",
            dateFormatTimeZone != null ? dateFormatTimeZone.getID() : null));
    xml.append(XmlHandler.addTagValue("lenient_string_to_number", lenientStringToNumber));
    if (!Utils.isEmpty(stringEncoding)) {
      xml.append(XmlHandler.addTagValue("string_encoding", stringEncoding));
    }

    xml.append(XmlHandler.closeTag(XML_META_TAG));

    return xml.toString();
  }

  @Override
  public String getDataXml(Object object) throws IOException {
    StringBuilder xml = new StringBuilder();

    String string;

    if (object != null) {
      try {
        switch (storageType) {
          case STORAGE_TYPE_NORMAL:
            // Handle Content -- only when not NULL
            //
            string =
                switch (getType()) {
                  case TYPE_STRING -> (String) object;
                  case TYPE_NUMBER -> Double.toString((Double) object);
                  case TYPE_INTEGER -> Long.toString((Long) object);
                  case TYPE_DATE -> XmlHandler.date2string((Date) object);
                  case TYPE_BIGNUMBER -> object.toString();
                  case TYPE_BOOLEAN -> Boolean.toString((Boolean) object);
                  case TYPE_BINARY -> XmlHandler.encodeBinaryData((byte[]) object);
                  case TYPE_TIMESTAMP -> XmlHandler.timestamp2string((Timestamp) object);
                  case TYPE_INET -> object.toString();
                  default ->
                      throw new IOException(
                          this + " : Unable to serialize data type to XML " + getType());
                };

            break;

          case STORAGE_TYPE_BINARY_STRING:
            // Handle binary string content -- only when not NULL
            // In this case, we opt not to convert anything at all for speed.
            // That way, we can save on CPU power.
            // Since the streams can be compressed, volume shouldn't be an issue
            // at all.
            //
            string = XmlHandler.addTagValue("binary-string", (byte[]) object);
            xml.append(XmlHandler.openTag(XML_DATA_TAG))
                .append(string)
                .append(XmlHandler.closeTag(XML_DATA_TAG));
            return xml.toString();

          case STORAGE_TYPE_INDEXED:
            // Just an index
            string = XmlHandler.addTagValue("index-value", (Integer) object);
            break;

          default:
            throw new IOException(this + MSG_UNKNOWN_STORAGE_TYPE + getStorageType());
        }
      } catch (ClassCastException e) {
        throw new HopRuntimeException(
            this
                + MSG_DATA_TYPE_ERROR
                + object.getClass().getName()
                + MSG_OBJECT
                + object
                + MSG_DOES_NOT_CORRESPOND
                + toStringMeta()
                + "]",
            e);
      } catch (Exception e) {
        throw new HopRuntimeException(this + " : there was a value XML encoding error", e);
      }
    } else {
      // If the object is null: give an empty string
      //
      string = "";
    }
    xml.append(XmlHandler.addTagValue(XML_DATA_TAG, string));

    return xml.toString();
  }

  /**
   * Convert a data XML node to an Object that corresponds to the metadata. This is basically String
   * to Object conversion that is being done.
   *
   * @param node the node to retrieve the data value from
   * @return the converted data value
   * @throws org.apache.hop.core.exception.HopException thrown in case there is a problem with the
   *     XML to object conversion
   */
  @Override
  public Object getValue(Node node) throws HopException {

    switch (storageType) {
      case STORAGE_TYPE_NORMAL:
        String valueString = XmlHandler.getNodeValue(node);
        if (Utils.isEmpty(valueString)) {
          return null;
        }

        // Handle Content -- only when not NULL
        //
        return switch (getType()) {
          case TYPE_STRING -> valueString;
          case TYPE_NUMBER -> Double.parseDouble(valueString);
          case TYPE_INTEGER -> Long.parseLong(valueString);
          case TYPE_DATE -> XmlHandler.stringToDate(valueString);
          case TYPE_TIMESTAMP -> XmlHandler.stringToTimestamp(valueString);
          case TYPE_BIGNUMBER -> new BigDecimal(valueString);
          case TYPE_BOOLEAN -> "Y".equalsIgnoreCase(valueString);
          case TYPE_BINARY ->
              XmlHandler.stringToBinary(XmlHandler.getTagValue(node, "binary-value"));
          default ->
              throw new HopException(
                  this
                      + " : Unable to de-serialize '"
                      + valueString
                      + "' from XML for data type "
                      + getType());
        };

      case STORAGE_TYPE_BINARY_STRING:
        // Handle binary string content -- only when not NULL
        // In this case, we opt not to convert anything at all for speed.
        // That way, we can save on CPU power.
        // Since the streams can be compressed, volume shouldn't be an issue at
        // all.
        //
        String binaryString = XmlHandler.getTagValue(node, "binary-string");
        if (Utils.isEmpty(binaryString)) {
          return null;
        }

        return XmlHandler.stringToBinary(binaryString);

      case STORAGE_TYPE_INDEXED:
        String indexString = XmlHandler.getTagValue(node, "index-value");
        if (Utils.isEmpty(indexString)) {
          return null;
        }

        return Integer.parseInt(indexString);

      default:
        throw new HopException(this + MSG_UNKNOWN_STORAGE_TYPE + getStorageType());
    }
  }

  /**
   * get an array of String describing the possible types a Value can have.
   *
   * @return an array of String describing the possible types a Value can have.
   */
  public static final String[] getTypes() {

    return ValueMetaFactory.getValueMetaNames();
  }

  /**
   * Get an array of String describing the possible types a Value can have.
   *
   * @return an array of String describing the possible types a Value can have.
   */
  public static final String[] getAllTypes() {

    return ValueMetaFactory.getAllValueMetaNames();
  }

  /**
   * TODO: change Desc to Code all over the place. Make sure we can localise this stuff later on.
   *
   * @param type the type
   * @return the description (code) of the type
   */
  public static final String getTypeDesc(int type) {

    return ValueMetaFactory.getValueMetaName(type);
  }

  /**
   * Convert the String description of a type to an integer type.
   *
   * @param desc The description of the type to convert
   * @return The integer type of the given String. (IValueMeta.TYPE_...)
   */
  public static final int getType(String desc) {

    return ValueMetaFactory.getIdForValueMeta(desc);
  }

  /**
   * Convert the String description of a storage type to an integer type.
   *
   * @param desc The description of the storage type to convert
   * @return The integer storage type of the given String. (IValueMeta.STORAGE_TYPE_...) or -1 if
   *     the storage type code not be found.
   */
  public static final int getStorageType(String desc) {
    for (int i = 0; i < storageTypeCodes.length; i++) {
      if (storageTypeCodes[i].equalsIgnoreCase(desc)) {
        return i;
      }
    }

    return -1;
  }

  public static final String getStorageTypeCode(int storageType) {
    if (storageType >= STORAGE_TYPE_NORMAL && storageType <= STORAGE_TYPE_INDEXED) {
      return storageTypeCodes[storageType];
    }
    return null;
  }

  /**
   * Determine if an object is null. This is the case if data==null or if it's an empty string.
   *
   * @param data the object to test
   * @return true if the object is considered null.
   * @throws HopValueException in case there is a conversion error (only thrown in case of lazy
   *     conversion)
   */
  @Override
  public boolean isNull(Object data) throws HopValueException {
    //noinspection deprecation
    return isNull(data, emptyStringAndNullAreDifferent);
  }

  /**
   * @deprecated
   * @param data to check
   * @param emptyStringDiffersFromNull does empty differ from null?
   * @return boolean if null
   * @throws HopValueException Do not use this method directly! It is for tests!
   */
  @Deprecated(since = "1.0")
  boolean isNull(Object data, boolean emptyStringDiffersFromNull) throws HopValueException {
    try {
      Object value = data;

      if (isStorageBinaryString()) {
        if (value == null || !emptyStringDiffersFromNull && ((byte[]) value).length == 0) {
          return true; // shortcut
        }
        value = convertBinaryStringToNativeType((byte[]) data);
      }

      // Re-check for null, even for lazy conversion.
      // A value (5 spaces for example) can be null after trim and conversion
      //
      if (value == null) {
        return true;
      }

      if (emptyStringDiffersFromNull) {
        return false;
      }

      // If it's a string and the string is empty, it's a null value as well
      //
      return isString() && value.toString().isEmpty();

      // We tried everything else so we assume this value is not null.
      //
    } catch (ClassCastException e) {
      throw new HopRuntimeException(
          "Unable to verify if [" + this + "] is null or not because of an error:" + e, e);
    }
  }

  /**
   * Compare 2 values of the same data type
   *
   * @param data1 the first value
   * @param data2 the second value
   * @return 0 if the values are equal, -1 if data1 is smaller than data2 and +1 if it's larger.
   * @throws HopValueException In case we get conversion errors
   */
  @Override
  public int compare(Object data1, Object data2) throws HopValueException {
    boolean n1 = isNull(data1);
    boolean n2 = isNull(data2);

    if (n1 && !n2) {
      if (isSortedDescending()) {
        // BACKLOG-14028
        return 1;
      } else {
        return -1;
      }
    }
    if (!n1 && n2) {
      if (isSortedDescending()) {
        return -1;
      } else {
        return 1;
      }
    }
    if (n1 && n2) {
      return 0;
    }

    int cmp = 0;

    // If a comparator is not provided, default to the type comparisons
    if (comparator == null) {
      cmp = typeCompare(data1, data2);
    } else {
      cmp = comparator.compare(data1, data2);
    }

    if (isSortedDescending()) {
      return -cmp;
    } else {
      return cmp;
    }
  }

  protected int typeCompare(Object data1, Object data2) throws HopValueException {
    int cmp = 0;
    switch (getType()) {
      case TYPE_STRING:
        String one = getString(data1);
        String two = getString(data2);

        if (ignoreWhitespace) {
          one = one.trim();
          two = two.trim();
        }

        if (collatorDisabled) {
          if (caseInsensitive) {
            cmp = one.compareToIgnoreCase(two);
          } else {
            cmp = one.compareTo(two);
          }
        } else {
          cmp = collator.compare(one, two);
        }
        break;

      case TYPE_INTEGER:
        cmp = getInteger(data1).compareTo(getInteger(data2));
        break;

      case TYPE_NUMBER:
        cmp = Double.compare(getNumber(data1), getNumber(data2));
        break;

      case TYPE_DATE:
        cmp = Long.valueOf(getDate(data1).getTime()).compareTo(getDate(data2).getTime());
        break;

      case TYPE_BIGNUMBER:
        cmp = getBigNumber(data1).compareTo(getBigNumber(data2));
        break;

      case TYPE_BOOLEAN:
        if (getBoolean(data1).booleanValue() == getBoolean(data2).booleanValue()) {
          cmp = 0; // true == true, false == false
        } else if (getBoolean(data1) && !getBoolean(data2)) {
          cmp = 1; // true > false
        } else {
          cmp = -1; // false < true
        }
        break;

      case TYPE_BINARY:
        cmp = Integer.signum(Arrays.compareUnsigned((byte[]) data1, (byte[]) data2));
        break;
      default:
        throw new HopValueException(
            this + " : Comparing values can not be done with data type : " + getType());
    }
    return cmp;
  }

  /**
   * Compare 2 values of the same data type
   *
   * @param data1 the first value
   * @param meta2 the second value's metadata
   * @param data2 the second value
   * @return 0 if the values are equal, -1 if data1 is smaller than data2 and +1 if it's larger.
   * @throws HopValueException In case we get conversion errors
   */
  @Override
  public int compare(Object data1, IValueMeta meta2, Object data2) throws HopValueException {
    if (meta2 == null) {
      throw new HopValueException(
          toStringMeta()
              + " : Second meta data (meta2) is null, please check one of the previous transforms.");
    }

    try {
      // Before we can compare data1 to data2 we need to make sure they have the
      // same data type etc.
      //
      if (getType() == meta2.getType()) {
        if (getStorageType() == meta2.getStorageType()) {
          return compare(data1, data2);
        }

        // Convert the storage type to compare the data.
        //
        switch (getStorageType()) {
          case STORAGE_TYPE_NORMAL:
            return compare(data1, meta2.convertToNormalStorageType(data2));
          case STORAGE_TYPE_BINARY_STRING:
            if (storageMetadata != null
                && storageMetadata.getConversionMask() != null
                && !meta2.isNumber()) {
              // BACKLOG-18754 - if there is a storage conversion mask, we should use
              // it as the mask for meta2 (meta2 can have specific storage type and type, so
              // it can't be used directly to convert data2 to binary string)
              IValueMeta meta2StorageMask = meta2.clone();
              meta2StorageMask.setConversionMask(storageMetadata.getConversionMask());
              return compare(data1, meta2StorageMask.convertToBinaryStringStorageType(data2));
            } else {
              return compare(data1, meta2.convertToBinaryStringStorageType(data2));
            }
          case STORAGE_TYPE_INDEXED:
            return switch (meta2.getStorageType()) {
              case STORAGE_TYPE_INDEXED ->
                  compare(data1, data2); // not accessible, just to make sure.
              case STORAGE_TYPE_NORMAL -> -meta2.compare(data2, convertToNormalStorageType(data1));
              case STORAGE_TYPE_BINARY_STRING ->
                  -meta2.compare(data2, convertToBinaryStringStorageType(data1));
              default ->
                  throw new HopValueException(
                      meta2.toStringMeta() + " : Unknown storage type : " + meta2.getStorageType());
            };
          default:
            throw new HopValueException(
                toStringMeta() + " : Unknown storage type : " + getStorageType());
        }
      } else if (IValueMeta.TYPE_INTEGER == getType()
          && IValueMeta.TYPE_NUMBER == meta2.getType()) {
        // BACKLOG-18738
        // compare Double to Integer
        return -meta2.compare(data2, meta2.convertData(this, data1));
      }

      // If the data types are not the same, the first one is the driver...
      // The second data type is converted to the first one.
      //
      return compare(data1, convertData(meta2, data2));
    } catch (Exception e) {
      throw new HopValueException(
          toStringMeta() + " : Unable to compare with value [" + meta2.toStringMeta() + "]", e);
    }
  }

  /**
   * Convert the specified data to the data type specified in this object.
   *
   * @param meta2 the metadata of the object to be converted
   * @param data2 the data of the object to be converted
   * @return the object in the data type of this value metadata object
   * @throws HopValueException in case there is a data conversion error
   */
  @Override
  public Object convertData(IValueMeta meta2, Object data2) throws HopValueException {
    return switch (getType()) {
      case TYPE_NONE, TYPE_STRING -> meta2.getString(data2);
      case TYPE_NUMBER -> meta2.getNumber(data2);
      case TYPE_INTEGER -> meta2.getInteger(data2);
      case TYPE_DATE -> toDate(meta2.getDate(data2));
      case TYPE_BIGNUMBER -> meta2.getBigNumber(data2);
      case TYPE_BOOLEAN -> meta2.getBoolean(data2);
      case TYPE_BINARY -> meta2.getBinary(data2);
      case TYPE_JSON -> meta2.getJson(data2);
      default -> throw new HopValueException(this + CONST_CANNOT_CONVERT + getType());
    };
  }

  /**
   * Convert the specified data to the data type specified in this object. For String conversion, be
   * compatible with version 2.5.2.
   *
   * @param meta2 the metadata of the object to be converted
   * @param data2 the data of the object to be converted
   * @return the object in the data type of this value metadata object
   * @throws HopValueException in case there is a data conversion error
   */
  @Override
  public Object convertDataCompatible(IValueMeta meta2, Object data2) throws HopValueException {
    return switch (getType()) {
      case TYPE_STRING -> meta2.getCompatibleString(data2);
      case TYPE_NUMBER -> meta2.getNumber(data2);
      case TYPE_INTEGER -> meta2.getInteger(data2);
      case TYPE_DATE -> toDate(meta2.getDate(data2));
      case TYPE_BIGNUMBER -> meta2.getBigNumber(data2);
      case TYPE_BOOLEAN -> meta2.getBoolean(data2);
      case TYPE_BINARY -> meta2.getBinary(data2);
      case TYPE_JSON -> meta2.getJson(data2);
      default -> throw new HopValueException(this + CONST_CANNOT_CONVERT + getType());
    };
  }

  /**
   * A conversion to Date must not keep a {@link java.sql.Timestamp} or {@link java.sql.Date}. Both
   * extend {@link Date}, and JDBC treats those subclasses differently. An instance that is already
   * a plain {@code Date} is returned as-is. Timestamp fields do not use this method.
   */
  private static Date toDate(Date date) {
    if (date == null || date.getClass() == Date.class) {
      return date;
    }
    return new Date(date.getTime());
  }

  /**
   * Convert an object to the data type specified in the conversion metadata
   *
   * @param data The data
   * @return The data converted to the storage data type
   * @throws HopValueException in case there is a conversion error.
   */
  @Override
  public Object convertDataUsingConversionMetaData(Object data) throws HopValueException {
    if (conversionMetadata == null) {
      throw new HopValueException(
          "API coding error: please specify the conversion metadata before attempting to convert value "
              + name);
    }

    // Suppose we have an Integer 123, length 5
    // The string variation of this is " 00123"
    // To convert this back to an Integer we use the storage metadata
    // Specifically, in method convertStringToInteger() we consult the
    // storageMetaData to get the correct conversion mask
    // That way we're always sure that a conversion works both ways.
    //
    switch (conversionMetadata.getType()) {
      case TYPE_STRING:
        return getString(data);
      case TYPE_INTEGER:
        return getInteger(data);
      case TYPE_NUMBER:
        return getNumber(data);
      case TYPE_DATE:
        return getDate(data);
      case TYPE_BIGNUMBER:
        return getBigNumber(data);
      case TYPE_BOOLEAN:
        return getBoolean(data);
      case TYPE_BINARY:
        return getBinary(data);
      case TYPE_TIMESTAMP:
        return getDate(data);
      case TYPE_JSON:
        return getJson(data);
      default:
        // Generic plugin-aware path
        try {
          return conversionMetadata.convertData(this, data);
        } catch (Exception e) {
          throw new HopValueException(this + CONST_CANNOT_CONVERT + conversionMetadata.getType());
        }
    }
  }

  /**
   * Convert the specified string to the data type specified in this object.
   *
   * @param pol the string to be converted
   * @param convertMeta the metadata of the object (only string type) to be converted
   * @param nullIf set the object to null if pos equals nullif (IgnoreCase)
   * @param ifNull set the object to ifNull when pol is empty or null
   * @param trimType the trim type to be used (IValueMeta.TRIM_TYPE_XXX)
   * @return the object in the data type of this value metadata object
   * @throws HopValueException in case there is a data conversion error
   */
  @Override
  public Object convertDataFromString(
      String pol, IValueMeta convertMeta, String nullIf, String ifNull, int trimType)
      throws HopValueException {
    if (convertMeta == null) {
      throw new HopValueException(
          "API coding error: convertMeta input parameter should not be equals to null");
    }
    // null handling and conversion of value to null
    //
    String nullValue = nullIf;
    int inValueType = convertMeta.getType();
    int outValueType = getType();

    if (nullValue == null) {
      nullValue =
          switch (inValueType) {
            case IValueMeta.TYPE_BOOLEAN -> Const.NULL_BOOLEAN;
            case IValueMeta.TYPE_STRING -> Const.NULL_STRING;
            case IValueMeta.TYPE_BIGNUMBER -> Const.NULL_BIGNUMBER;
            case IValueMeta.TYPE_NUMBER -> Const.NULL_NUMBER;
            case IValueMeta.TYPE_INTEGER -> Const.NULL_INTEGER;
            case IValueMeta.TYPE_DATE -> Const.NULL_DATE;
            case IValueMeta.TYPE_BINARY -> Const.NULL_BINARY;
            default -> Const.NULL_NONE;
          };
    }

    // See if we need to convert a null value into a String
    // For example, we might want to convert null into "Empty".
    //
    if (!Utils.isEmpty(ifNull)
        && (Utils.isEmpty(pol)
            || pol.equalsIgnoreCase(Const.rightPad(new StringBuilder(nullValue), pol.length())))) {
      // Note that you can't pull the pad method up here as a nullComp variable
      // because you could get an NPE since you haven't checked isEmpty(pol)
      // yet!
      pol = ifNull;
    }

    // See if the polled value is empty
    // In that case, we have a null value on our hands...
    boolean isStringValue = outValueType == IValueMeta.TYPE_STRING;
    Object emptyValue = isStringValue ? Const.NULL_STRING : null;

    boolean isEmptyAndNullDiffer =
        convertStringToBoolean(
            Const.NVL(System.getProperty(Const.HOP_EMPTY_STRING_DIFFERS_FROM_NULL, "N"), "N"));

    if (pol == null && isStringValue && isEmptyAndNullDiffer) {
      pol = Const.NULL_STRING;
    }

    if (pol == null) {
      return null;
    } else if (Utils.isEmpty(pol) && !isStringValue) {
      return null;
    } else {
      // if the null_value is specified, we try to match with that.
      //
      if (!Utils.isEmpty(nullValue)) {
        if (nullValue.length() <= pol.length()
            && pol.equalsIgnoreCase(Const.rightPad(new StringBuilder(nullValue), pol.length()))) {
          // If the polled value is equal to the spaces right-padded null_value,
          // we have a match
          //
          return emptyValue;
        }
      } else {
        // Verify if there are only spaces in the polled value...
        // We consider that empty as well...
        //
        if (Const.onlySpaces(pol)) {
          return emptyValue;
        }
      }
    }

    // Trim if needed
    pol = Const.trimToType(pol, trimType);

    // On with the regular program...
    // Simply call the ValueMeta routines to do the conversion
    // We need to do some effort here: copy all
    //
    return convertData(convertMeta, pol);
  }

  /**
   * Calculate the hashcode of the specified data object
   *
   * @param object the data value to calculate a hashcode for
   * @return the calculated hashcode
   * @throws HopValueException
   */
  @Override
  public int hashCode(Object object) throws HopValueException {
    int hash = 0;

    if (isNull(object)) {
      switch (getType()) {
        case TYPE_BOOLEAN:
          hash ^= 1;
          break;
        case TYPE_DATE:
          hash ^= 2;
          break;
        case TYPE_NUMBER:
          hash ^= 4;
          break;
        case TYPE_STRING:
          hash ^= 8;
          break;
        case TYPE_INTEGER:
          hash ^= 16;
          break;
        case TYPE_BIGNUMBER:
          hash ^= 32;
          break;
        case TYPE_BINARY:
          hash ^= 64;
          break;
        case TYPE_TIMESTAMP:
          hash ^= 128;
          break;
        case TYPE_INET:
          hash ^= 256;
          break;
        case TYPE_JSON:
          hash ^= 512;
          break;
        case TYPE_NONE:
          break;
        default:
          break;
      }
    } else {
      switch (getType()) {
        case TYPE_BOOLEAN:
          hash ^= getBoolean(object).hashCode();
          break;
        case TYPE_DATE:
          hash ^= getDate(object).hashCode();
          break;
        case TYPE_INTEGER:
          hash ^= getInteger(object).hashCode();
          break;
        case TYPE_NUMBER:
          hash ^= getNumber(object).hashCode();
          break;
        case TYPE_STRING:
          hash ^= getString(object).hashCode();
          break;
        case TYPE_BIGNUMBER:
          hash ^= getBigNumber(object).hashCode();
          break;
        case TYPE_BINARY:
          hash ^= Arrays.hashCode((byte[]) object);
          break;
        case TYPE_TIMESTAMP:
          hash ^= object.hashCode();
          break;
        case TYPE_INET:
          hash ^= object.hashCode();
          break;
        case TYPE_JSON:
          hash ^= object.hashCode();
          break;
        case TYPE_NONE:
          break;
        default:
          break;
      }
    }

    return hash;
  }

  /**
   * @return the storageMetadata
   */
  @Override
  @JsonIgnore
  public IValueMeta getStorageMetadata() {
    return storageMetadata;
  }

  /**
   * @param storageMetadata the storageMetadata to set
   */
  @Override
  public void setStorageMetadata(IValueMeta storageMetadata) {
    this.storageMetadata = storageMetadata;
    compareStorageAndActualFormat();
  }

  protected void compareStorageAndActualFormat() {

    if (storageMetadata == null) {
      identicalFormat = true;
    } else {

      // If a trim type is set, we need to at least try to trim the strings.
      // In that case, we have to set the identical format off.
      //
      if (trimType != TRIM_TYPE_NONE) {
        identicalFormat = false;
      } else {

        // If there is a string encoding set and it's the same encoding in the
        // binary string, then we don't have to convert
        // If there are no encodings set, then we're certain we don't have to
        // convert as well.
        //
        if ((getStringEncoding() != null
                && getStringEncoding().equals(storageMetadata.getStringEncoding()))
            || (getStringEncoding() == null && storageMetadata.getStringEncoding() == null)) {

          // However, perhaps the conversion mask changed since we read the
          // binary string?
          // The output can be different from the input. If the mask is
          // different, we need to do conversions.
          // Otherwise, we can just ignore it...
          //
          if (isDate()) {
            identicalFormat =
                (getConversionMask() != null
                        && getConversionMask().equals(storageMetadata.getConversionMask()))
                    || (getConversionMask() == null && storageMetadata.getConversionMask() == null);
          } else if (isBoolean()) {
            // The Boolean mask decides the text, and without one the length does (Y/N or
            // true/false). The stored bytes can only be written as they are if both agree.
            //
            String[] texts = getBooleanMaskTexts(getConversionMask());
            String[] storageTexts = getBooleanMaskTexts(storageMetadata.getConversionMask());
            if (texts == null && storageTexts == null) {
              identicalFormat = getLength() == storageMetadata.getLength();
            } else {
              identicalFormat = Arrays.equals(texts, storageTexts);
            }
          } else if (isNumeric()) {
            // Check the lengths first
            //
            if (getLength() != storageMetadata.getLength()) {
              identicalFormat = false;
            } else if (getPrecision() != storageMetadata.getPrecision()) {
              identicalFormat = false;
            } else if ((getConversionMask() != null
                    && getConversionMask().equals(storageMetadata.getConversionMask())
                || (getConversionMask() == null && storageMetadata.getConversionMask() == null))) {
              // For the same reasons as above, if the conversion mask, the
              // decimal or the grouping symbol changes
              // we need to convert from the binary strings to the target data
              // type and then back to a string in the required format.
              //
              if ((getGroupingSymbol() != null
                      && getGroupingSymbol().equals(storageMetadata.getGroupingSymbol()))
                  || (getConversionMask() == null && storageMetadata.getConversionMask() == null)) {
                identicalFormat =
                    (getDecimalFormat(false) != null
                            && getDecimalFormat(false)
                                .equals(storageMetadata.getDecimalFormat(false)))
                        || (getDecimalFormat(false) == null
                            && storageMetadata.getDecimalFormat(false) == null);
              } else {
                identicalFormat = false;
              }
            } else {
              identicalFormat = false;
            }
          } else {
            // String and the other non-numeric types: matching encodings mean the stored bytes
            // already have this field's format.
            identicalFormat = true;
          }
        } else {
          // The bytes were stored in another encoding, so they have to be decoded with the storage
          // metadata before this field can use them.
          identicalFormat = false;
        }
      }
    }
  }

  /**
   * @return the trimType
   */
  @Override
  public int getTrimType() {
    return trimType;
  }

  /**
   * @param trimType the trimType to set
   */
  @Override
  public void setTrimType(int trimType) {
    this.trimType = trimType;
  }

  public static final int getTrimTypeByCode(String tt) {
    if (tt == null) {
      return 0;
    }

    for (int i = 0; i < trimTypeCode.length; i++) {
      if (trimTypeCode[i].equalsIgnoreCase(tt)) {
        return i;
      }
    }
    return 0;
  }

  public static final int getTrimTypeByDesc(String tt) {
    if (tt == null) {
      return 0;
    }

    for (int i = 0; i < trimTypeDesc.length; i++) {
      if (trimTypeDesc[i].equalsIgnoreCase(tt)) {
        return i;
      }
    }

    // If this fails, try to match using the code.
    return getTrimTypeByCode(tt);
  }

  public static final String getTrimTypeCode(int i) {
    if (i < 0 || i >= trimTypeCode.length) {
      return trimTypeCode[0];
    }
    return trimTypeCode[i];
  }

  public static final String getTrimTypeDesc(int i) {
    if (i < 0 || i >= trimTypeDesc.length) {
      return trimTypeDesc[0];
    }
    return trimTypeDesc[i];
  }

  public static final String getRoundingTypeDesc(String code) {
    for (int i = 0; i < roundingTypeCode.length; i++) {
      if (roundingTypeCode[i].equalsIgnoreCase(code)) {
        return roundingTypeDesc[i];
      }
    }
    // return half_even as default
    return roundingTypeDesc[5];
  }

  public static final String getRoundingTypeCode(String desc) {
    for (int i = 0; i < roundingTypeDesc.length; i++) {
      if (roundingTypeDesc[i].equalsIgnoreCase(desc)) {
        return roundingTypeCode[i];
      }
    }
    // return half_even as default
    return roundingTypeCode[5];
  }

  /**
   * @return the conversionMetadata
   */
  @Override
  @JsonIgnore
  public IValueMeta getConversionMetadata() {
    return conversionMetadata;
  }

  /**
   * @param conversionMetadata the conversionMetadata to set
   */
  @Override
  public void setConversionMetadata(IValueMeta conversionMetadata) {
    this.conversionMetadata = conversionMetadata;
  }

  /**
   * @return true if the String encoding used (storage) is single byte encoded.
   */
  @Override
  public boolean isSingleByteEncoding() {
    return singleByteEncoding;
  }

  /**
   * @return the number of binary string to native data type conversions done with this object
   *     conversions
   */
  @Override
  public long getNumberOfBinaryStringConversions() {
    return numberOfBinaryStringConversions;
  }

  /**
   * @param numberOfBinaryStringConversions the number of binary string to native data type done
   *     with this object conversions to set
   */
  @Override
  public void setNumberOfBinaryStringConversions(long numberOfBinaryStringConversions) {
    this.numberOfBinaryStringConversions = numberOfBinaryStringConversions;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#isAutoIncrement()
   */
  @Override
  public boolean isOriginalAutoIncrement() {
    return originalAutoIncrement;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setAutoIncrement(boolean)
   */
  @Override
  public void setOriginalAutoIncrement(boolean originalAutoIncrement) {
    this.originalAutoIncrement = originalAutoIncrement;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#getColumnType()
   */
  @Override
  public int getOriginalColumnType() {
    return originalColumnType;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setColumnType(int)
   */
  @Override
  public void setOriginalColumnType(int originalColumnType) {
    this.originalColumnType = originalColumnType;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#getColumnTypeName()
   */
  @Override
  public String getOriginalColumnTypeName() {
    return originalColumnTypeName;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setColumnTypeName(java.lang.String)
   */
  @Override
  public void setOriginalColumnTypeName(String originalColumnTypeName) {
    this.originalColumnTypeName = originalColumnTypeName;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#isNullable()
   */
  @Override
  public int isOriginalNullable() {
    return originalNullable;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setNullable(int)
   */
  @Override
  public void setOriginalNullable(int originalNullable) {
    this.originalNullable = originalNullable;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#getPrecision()
   */
  @Override
  public int getOriginalPrecision() {
    return originalPrecision;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setPrecision(int)
   */
  @Override
  public void setOriginalPrecision(int originalPrecision) {
    this.originalPrecision = originalPrecision;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#getScale()
   */
  @Override
  public int getOriginalScale() {
    return originalScale;
  }

  @Override
  public int getOriginalNullable() {
    return originalNullable;
  }

  @Override
  public boolean getOriginalSigned() {
    return originalSigned;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setScale(int)
   */
  @Override
  public void setOriginalScale(int originalScale) {
    this.originalScale = originalScale;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#isSigned()
   */
  @Override
  public boolean isOriginalSigned() {
    return originalSigned;
  }

  /*
   * Original JDBC RecordSetMetaData
   *
   * @see java.sql.ResultSetMetaData#setOriginalSigned(boolean)
   */
  @Override
  public void setOriginalSigned(boolean originalSigned) {
    this.originalSigned = originalSigned;
  }

  /**
   * @return the bigNumberFormatting flag : true if BigNumbers of formatted as well
   */
  public boolean isBigNumberFormatting() {
    return bigNumberFormatting;
  }

  /**
   * @param bigNumberFormatting the bigNumberFormatting flag to set : true if BigNumbers of
   *     formatted as well
   */
  public void setBigNumberFormatting(boolean bigNumberFormatting) {
    this.bigNumberFormatting = bigNumberFormatting;
  }

  /**
   * @return The available trim type codes (NOT localized, use for persistence)
   */
  public static String[] getTrimTypeCodes() {
    return trimTypeCode;
  }

  /**
   * @return The available trim type descriptions (localized)
   */
  public static String[] getTrimTypeDescriptions() {
    return trimTypeDesc;
  }

  @Override
  public boolean requiresRealClone() {
    return type == TYPE_BINARY || type == TYPE_SERIALIZABLE;
  }

  /**
   * @return the lenientStringToNumber
   */
  @Override
  public boolean isLenientStringToNumber() {
    return lenientStringToNumber;
  }

  /**
   * @param lenientStringToNumber the lenientStringToNumber to set
   */
  @Override
  public void setLenientStringToNumber(boolean lenientStringToNumber) {
    this.lenientStringToNumber = lenientStringToNumber;
  }

  /**
   * @return the date format time zone
   */
  @Override
  public TimeZone getDateFormatTimeZone() {
    return dateFormatTimeZone;
  }

  /**
   * @param dateFormatTimeZone the date format time zone to set
   */
  @Override
  public void setDateFormatTimeZone(TimeZone dateFormatTimeZone) {
    this.dateFormatTimeZone = dateFormatTimeZone;
    dateFormatChanged = true;
  }

  @Override
  public boolean isIgnoreWhitespace() {
    return ignoreWhitespace;
  }

  @Override
  public void setIgnoreWhitespace(boolean ignoreWhitespace) {
    this.ignoreWhitespace = ignoreWhitespace;
  }

  /**
   * @deprecated Superseded by {@link org.apache.hop.core.database.types.StandardJdbcTypeMapper},
   *     which carries the single copy of these rules. This is one of three implementations that had
   *     drifted apart; callers will be migrated to the mapper and this method removed in a later
   *     release.
   */
  @Deprecated(since = "2.20")
  @Override
  public IValueMeta getValueFromSqlType(
      IVariables variables,
      DatabaseMeta databaseMeta,
      String name,
      ResultSetMetaData rm,
      int index,
      boolean ignoreLength,
      boolean lazyConversion)
      throws HopDatabaseException {
    try {
      int length = -1;
      int precision = -1;
      int valtype = IValueMeta.TYPE_NONE;
      boolean isClob = false;

      int type = rm.getColumnType(index);
      boolean signed = false;
      try {
        signed = rm.isSigned(index);
      } catch (Exception ignored) {
        // This JDBC Driver doesn't support the isSigned method
        // nothing more we can do here by catch the exception.
      }
      // This whole mapping is superseded by StandardJdbcTypeMapper together with the rules each
      // dialect declares; the vendor checks below name where each branch went. It is kept,
      // unwired and unchanged, as the record of what Hop did before those rules existed, and
      // JdbcTypeMappingCharacterizationTest compares the replacement against it.
      switch (type) {
        case Types.CHAR, Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR:
          // Character Large Object
          valtype = IValueMeta.TYPE_STRING;
          if (!ignoreLength) {
            length = rm.getColumnDisplaySize(index);
          }
          break;
        case Types.CLOB, Types.NCLOB:
          valtype = IValueMeta.TYPE_STRING;
          length = DatabaseMeta.CLOB_LENGTH;
          isClob = true;
          break;

        case Types.BIGINT:
          // verify Unsigned BIGINT overflow!
          //
          if (signed) {
            valtype = IValueMeta.TYPE_INTEGER;
            precision = 0; // Max 9.223.372.036.854.775.807
            length = 15;
          } else {
            valtype = IValueMeta.TYPE_BIGNUMBER;
            precision = 0; // Max 18.446.744.073.709.551.615
            length = 16;
          }
          break;

        case Types.INTEGER:
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 2.147.483.647
          length = 9;
          break;

        case Types.SMALLINT:
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 32.767
          length = 4;
          break;

        case Types.TINYINT:
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 127
          length = 2;
          break;

        case Types.DECIMAL, Types.DOUBLE, Types.FLOAT, Types.REAL, Types.NUMERIC:
          valtype = IValueMeta.TYPE_NUMBER;
          length = rm.getPrecision(index);
          precision = rm.getScale(index);
          if (length >= 126) {
            length = -1;
          }
          if (precision >= 126) {
            precision = -1;
          }

          if (type == Types.DOUBLE || type == Types.FLOAT || type == Types.REAL) {
            if (precision == 0) {
              precision = -1; // precision is obviously incorrect if the type if
              // Double/Float/Real
            }

            // If we're dealing with PostgreSQL and double precision types
            // Superseded by PostgreSqlDatabaseMeta, which declares this reading of a double
            // precision column.
            if (databaseMeta.getIDatabase().isPostgresVariant()
                && type == Types.DOUBLE
                && precision >= 16
                && length >= 16) {
              precision = -1;
              length = -1;
            }

            // MySQL: max resolution is double precision floating point (double)
            // The (12,31) that is given back is not correct
            // Superseded by ColumnTypeRules.OVERSCALED_APPROXIMATE_AS_UNSIZED_NUMBER, which
            // MySqlDatabaseMeta declares.
            if (databaseMeta.getIDatabase().isMySqlVariant() && precision >= length) {
              precision = -1;
              length = -1;
            }

            // if the length or precision needs a BIGNUMBER
            if (length > 15 || precision > 15) {
              valtype = IValueMeta.TYPE_BIGNUMBER;
            }
          } else {
            if (precision == 0) {
              if (length <= 18 && length > 0) { // Among others Oracle is affected
                // here.
                valtype = IValueMeta.TYPE_INTEGER; // Long can hold up to 18
                // significant digits
              } else if (length > 18) {
                valtype = IValueMeta.TYPE_BIGNUMBER;
              }
            } else { // we have a precision: keep NUMBER or change to BIGNUMBER?
              if (length > 15 || precision > 15) {
                valtype = IValueMeta.TYPE_BIGNUMBER;
              }
            }
          }

          // Superseded by PostgreSqlDatabaseMeta, which declares this reading of an
          // undefined numeric.
          if (databaseMeta.getIDatabase().isPostgresVariant()
              && type == Types.NUMERIC
              && length == 0
              && precision == 0) {
            // undefined size => arbitrary precision
            valtype = IValueMeta.TYPE_BIGNUMBER;
            length = -1;
            precision = -1;
          }

          // Superseded by OracleDatabaseMeta, which declares both readings and asks its own
          // strict big number option rather than the interface every dialect implements.
          if (databaseMeta.getIDatabase().isOracleVariant()) {
            if (precision == 0 && length == 38) {
              valtype =
                  databaseMeta.getIDatabase().isStrictBigNumberInterpretation()
                      ? TYPE_BIGNUMBER
                      : TYPE_INTEGER;
            }
            if (precision <= 0 && length <= 0) {
              // undefined size: BIGNUMBER,
              // precision on Oracle can be 38, too
              // big for a Number type
              valtype = IValueMeta.TYPE_BIGNUMBER;
              length = -1;
              precision = -1;
            }
          }

          break;

        case Types.TIMESTAMP:
          if (databaseMeta.supportsTimestampDataType()) {
            valtype = IValueMeta.TYPE_TIMESTAMP;
            length = rm.getScale(index);
          }
          break;
        case Types.DATE, Types.TIME:
          valtype = IValueMeta.TYPE_DATE;
          //
          // Superseded by ColumnTypeRules.YEAR_AS_INTEGER, which MySqlDatabaseMeta declares.
          if (databaseMeta.getIDatabase().isMySqlVariant()) {
            String property =
                databaseMeta.getConnectionProperties(variables).getProperty("yearIsDateType");
            if (property != null
                && property.equalsIgnoreCase(CONST_FALSE)
                && rm.getColumnTypeName(index).equalsIgnoreCase("YEAR")) {
              valtype = IValueMeta.TYPE_INTEGER;
              precision = 0;

              length = 4;
            }
          }
          // Superseded by TeradataDatabaseMeta, which declares the precision of one marker.
          if (databaseMeta.getIDatabase().isTeradataVariant()) {
            precision = 1;
          }
          break;

        case Types.BOOLEAN, Types.BIT:
          valtype = IValueMeta.TYPE_BOOLEAN;
          break;

        case Types.BINARY, Types.BLOB, Types.VARBINARY, Types.LONGVARBINARY:
          valtype = IValueMeta.TYPE_BINARY;

          if (databaseMeta.isDisplaySizeTwiceThePrecision()
              && (2 * rm.getPrecision(index)) == rm.getColumnDisplaySize(index)) {
            // set the length for "CHAR(X) FOR BIT DATA"
            length = rm.getPrecision(index);
            // Superseded by OracleDatabaseMeta, which declares RAW and LONG RAW as strings.
          } else if ((databaseMeta.getIDatabase().isOracleVariant())
              && (type == Types.VARBINARY || type == Types.LONGVARBINARY)) {
            // set the length for Oracle "RAW" or "LONGRAW" data types
            valtype = IValueMeta.TYPE_STRING;
            length = rm.getColumnDisplaySize(index);
            // Superseded by ColumnTypeRules.UNSIZED_VARIABLE_BINARY.
          } else if (databaseMeta.isMySqlVariant()
              && (type == Types.VARBINARY || type == Types.LONGVARBINARY)) {
            // don't call 'length = rm.getColumnDisplaySize(index);'
            length = -1; // keep the length to -1, e.g. for string functions (e.g.
            // CONCAT)
            // Superseded by SqliteDatabaseMeta, which declares binary as text.
          } else if (databaseMeta.getIDatabase().isSqliteVariant()) {
            valtype = IValueMeta.TYPE_STRING;
          } else {
            length = -1;
          }
          precision = -1;
          break;

        default:
          valtype = IValueMeta.TYPE_STRING;
          precision = rm.getScale(index);
          break;
      }

      IValueMeta v = ValueMetaFactory.createValueMeta(name, valtype);
      v.setLength(length);
      v.setPrecision(precision);
      v.setLargeTextField(isClob);

      getOriginalColumnMetadata(v, rm, index, ignoreLength);

      // See if we need to enable lazy conversion...
      //
      if (lazyConversion && valtype == IValueMeta.TYPE_STRING) {
        v.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
        // TODO set some encoding to go with this.

        // Also set the storage metadata. a copy of the parent, set to String too.
        //
        try {
          v.setStorageMetadata(ValueMetaFactory.createParseMeta(v));
        } catch (Exception e) {
          throw new SQLException(e);
        }
      }

      IValueMeta newV = null;
      try {
        // JSON type is handled here because its type is 1111 (Object) when reading from SQL
        newV = databaseMeta.getIDatabase().customizeValueFromSqlType(v, rm, index);
      } catch (SQLException e) {
        throw new SQLException(e);
      }
      return newV == null ? v : newV;
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Error determining value metadata from SQL resultset metadata", e);
    }
  }

  protected void getOriginalColumnMetadata(
      IValueMeta v, ResultSetMetaData rm, int index, boolean ignoreLength) throws SQLException {
    // Grab the comment as a description to the field as well.
    String comments = rm.getColumnLabel(index);
    v.setComments(comments);

    // get & store more result set meta data for later use
    int originalColumnType = rm.getColumnType(index);
    v.setOriginalColumnType(originalColumnType);

    String originalColumnTypeName = rm.getColumnTypeName(index);
    v.setOriginalColumnTypeName(originalColumnTypeName);

    int originalPrecision = -1;
    if (!ignoreLength) {
      // Throws exception on MySQL
      originalPrecision = rm.getPrecision(index);
    }
    v.setOriginalPrecision(originalPrecision);

    int originalScale = rm.getScale(index);
    v.setOriginalScale(originalScale);

    boolean originalSigned = false;
    try {
      originalSigned = rm.isSigned(index);
    } catch (Exception ignored) {
      // This JDBC Driver doesn't support the isSigned method.
      // Nothing more we can do here.
    }
    v.setOriginalSigned(originalSigned);
  }

  /**
   * @deprecated Superseded by {@link org.apache.hop.core.database.types.StandardJdbcTypeMapper}.
   *     This mapping had no callers left in Hop and had drifted from the one the engine actually
   *     uses; use the mapper instead.
   */
  @Deprecated(since = "2.20")
  @Override
  public IValueMeta getMetadataPreview(
      IVariables variables, DatabaseMeta databaseMeta, ResultSet rs) throws HopDatabaseException {

    try {
      // Get some info out of the resultset
      final String name = rs.getString("COLUMN_NAME");
      int originalColumnType = rs.getInt("DATA_TYPE");
      Object dg = rs.getObject("DECIMAL_DIGITS");
      int originalScale = dg == null ? 0 : rs.getInt("DECIMAL_DIGITS");
      int originalPrecision = rs.getInt("COLUMN_SIZE");
      int originalColumnDisplaySize = originalPrecision;
      String originalColumnTypeName = rs.getString("TYPE_NAME");
      String originalColumnLabel = rs.getString("REMARKS");
      int length = -1;
      int precision = -1;
      int valtype = IValueMeta.TYPE_NONE;
      boolean isClob = false;

      // This whole mapping is superseded by StandardJdbcTypeMapper together with the rules each
      // dialect declares; the vendor checks below name where each branch went. It is kept,
      // unwired and unchanged, as the record of what Hop did before those rules existed, and
      // JdbcTypeMappingCharacterizationTest compares the replacement against it.
      switch (originalColumnType) {
        case Types.CHAR, Types.VARCHAR, Types.NVARCHAR, Types.LONGVARCHAR:
          // Character Large Object
          valtype = IValueMeta.TYPE_STRING;
          length = originalColumnDisplaySize;
          break;

        case Types.CLOB, Types.NCLOB:
          valtype = IValueMeta.TYPE_STRING;
          length = DatabaseMeta.CLOB_LENGTH;
          isClob = true;
          break;

        case Types.BIGINT:
          // SQL BigInt is equivalent to a Java Long
          // And a Java Long is equivalent to an Apache Hop Integer.
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 9.223.372.036.854.775.807
          length = 15;
          break;

        case Types.INTEGER:
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 2.147.483.647
          length = 9;
          break;

        case Types.SMALLINT:
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 32.767
          length = 4;
          break;

        case Types.TINYINT:
          valtype = IValueMeta.TYPE_INTEGER;
          precision = 0; // Max 127
          length = 2;
          break;

        case Types.DECIMAL, Types.DOUBLE, Types.FLOAT, Types.REAL, Types.NUMERIC:
          valtype = IValueMeta.TYPE_NUMBER;
          length = originalPrecision;
          precision = originalScale;
          if (length >= 126) {
            length = -1;
          }
          if (precision >= 126) {
            precision = -1;
          }

          if (originalColumnType == Types.DOUBLE
              || originalColumnType == Types.FLOAT
              || originalColumnType == Types.REAL) {
            if (precision == 0) {
              precision = -1; // precision is obviously incorrect if the type if
              // Double/Float/Real
            }

            // If we're dealing with PostgreSQL and double precision types
            // Superseded by PostgreSqlDatabaseMeta, which declares this reading of a double
            // precision column.
            if (databaseMeta.getIDatabase().isPostgresVariant()
                && originalColumnType == Types.DOUBLE
                && precision >= 16
                && length >= 16) {
              precision = -1;
              length = -1;
            }

            // MySQL: max resolution is double precision floating point (double)
            // The (12,31) that is given back is not correct
            // Superseded by ColumnTypeRules.OVERSCALED_APPROXIMATE_AS_UNSIZED_NUMBER, which
            // MySqlDatabaseMeta declares.
            if (databaseMeta.isMySqlVariant()) {
              if (precision >= length) {
                precision = -1;
                length = -1;
                // MySQL: Double value is giving length of 22,
                // that exceeds the maximum length.
              } else if (originalColumnType == Types.DOUBLE && length > 15) {
                length = -1;
              }
            }

            // if the length or precision needs a BIGNUMBER
            if (length > 15 || precision > 15) {
              valtype = IValueMeta.TYPE_BIGNUMBER;
            }
          } else {
            if (precision == 0) {
              if (length <= 18 && length > 0) { // Among others Oracle is affected
                // here.
                valtype = IValueMeta.TYPE_INTEGER; // Long can hold up to 18
                // significant digits
              } else if (length > 18) {
                valtype = IValueMeta.TYPE_BIGNUMBER;
              }
            } else { // we have a precision: keep NUMBER or change to BIGNUMBER?
              if (length > 15 || precision > 15) {
                valtype = IValueMeta.TYPE_BIGNUMBER;
              }
            }
          }

          // Superseded by PostgreSqlDatabaseMeta, which declares this reading of an
          // undefined numeric.
          if (databaseMeta.getIDatabase().isPostgresVariant()
              && originalColumnType == Types.NUMERIC
              && length == 0
              && precision == 0) {
            // undefined size => arbitrary precision
            valtype = IValueMeta.TYPE_BIGNUMBER;
            length = -1;
            precision = -1;
          }

          // Superseded by OracleDatabaseMeta, which declares both readings and asks its own
          // strict big number option rather than the interface every dialect implements.
          if (databaseMeta.getIDatabase().isOracleVariant()) {
            if (precision == 0 && length == 38) {
              valtype =
                  databaseMeta.getIDatabase().isStrictBigNumberInterpretation()
                      ? TYPE_BIGNUMBER
                      : TYPE_INTEGER;
            }
            if (precision <= 0 && length <= 0) {
              // undefined size: BIGNUMBER,
              // precision on Oracle can be 38, too
              // big for a Number type
              valtype = IValueMeta.TYPE_BIGNUMBER;
              length = -1;
              precision = -1;
            }
          }

          break;

        case Types.TIMESTAMP:
          if (databaseMeta.supportsTimestampDataType()) {
            valtype = IValueMeta.TYPE_TIMESTAMP;
            length = originalScale;
          }
          break;
        case Types.TIME, Types.DATE:
          valtype = IValueMeta.TYPE_DATE;
          //
          // Superseded by ColumnTypeRules.YEAR_AS_INTEGER, which MySqlDatabaseMeta declares.
          if (databaseMeta.isMySqlVariant()) {
            String property =
                databaseMeta.getConnectionProperties(variables).getProperty("yearIsDateType");
            if (property != null
                && property.equalsIgnoreCase(CONST_FALSE)
                && "YEAR".equalsIgnoreCase(originalColumnTypeName)) {
              valtype = IValueMeta.TYPE_INTEGER;
              precision = 0;
              length = 4;
              break;
            }
          }
          // Superseded by TeradataDatabaseMeta, which declares the precision of one marker.
          if (databaseMeta.getIDatabase().isTeradataVariant()) {
            precision = 1;
          }
          break;

        case Types.BOOLEAN, Types.BIT:
          valtype = IValueMeta.TYPE_BOOLEAN;
          break;

        case Types.BINARY, Types.BLOB, Types.VARBINARY, Types.LONGVARBINARY:
          valtype = IValueMeta.TYPE_BINARY;

          IDatabase db = databaseMeta.getIDatabase();
          // isOracle is never read: the check below derives it again. Dead with this copy.
          boolean isOracle = db.isOracleVariant();

          if (databaseMeta.isDisplaySizeTwiceThePrecision()
              && (2 * originalPrecision) == originalColumnDisplaySize) {
            // set the length for "CHAR(X) FOR BIT DATA"
            length = originalPrecision;
            // Superseded by OracleDatabaseMeta, which declares RAW and LONG RAW as strings.
          } else if ((databaseMeta.getIDatabase().isOracleVariant())
              && (originalColumnType == Types.VARBINARY
                  || originalColumnType == Types.LONGVARBINARY)) {
            // set the length for Oracle "RAW" or "LONGRAW" data types
            valtype = IValueMeta.TYPE_STRING;
            length = originalColumnDisplaySize;
            // Superseded by ColumnTypeRules.UNSIZED_VARIABLE_BINARY.
          } else if (databaseMeta.isMySqlVariant()
              && (originalColumnType == Types.VARBINARY
                  || originalColumnType == Types.LONGVARBINARY)) {
            // don't call 'length = rm.getColumnDisplaySize(index);'
            length = -1; // keep the length to -1, e.g. for string functions (e.g.
            // CONCAT)
            // Superseded by SqliteDatabaseMeta, which declares binary as text.
          } else if (databaseMeta.getIDatabase().isSqliteVariant()) {
            valtype = IValueMeta.TYPE_STRING;
          } else {
            length = -1;
          }
          precision = -1;
          break;

        default:
          valtype = IValueMeta.TYPE_STRING;
          precision = originalScale;
          break;
      }

      IValueMeta v = ValueMetaFactory.createValueMeta(name, valtype);
      v.setLength(length);
      v.setPrecision(precision);
      v.setLargeTextField(isClob);

      // Grab the comment as a description to the field as well.
      v.setComments(originalColumnLabel);
      v.setOriginalColumnType(originalColumnType);
      v.setOriginalColumnTypeName(originalColumnTypeName);
      v.setOriginalPrecision(originalPrecision);
      v.setOriginalScale(originalScale);
      v.setOriginalSigned(originalSigned);

      return v;
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Error determining value metadata from SQL resultset metadata", e);
    }
  }

  /**
   * Get a value from a result set column based on the current value metadata
   *
   * @param iDatabase the database metadata to use
   * @param resultSet The JDBC result set, already positioned on a row
   * @param index The column index (0-based)
   * @return The Hop native data type based on the value metadata
   * @throws HopDatabaseException in case something goes wrong.
   */
  @Override
  public Object getValueFromResultSet(IDatabase iDatabase, ResultSet resultSet, int index)
      throws HopDatabaseException {
    try {
      Object data = null;

      switch (getType()) {
        case IValueMeta.TYPE_BOOLEAN:
          data = resultSet.getBoolean(index + 1);
          break;
        case IValueMeta.TYPE_NUMBER:
          data = resultSet.getDouble(index + 1);
          break;
        case IValueMeta.TYPE_BIGNUMBER:
          data = resultSet.getBigDecimal(index + 1);
          break;
        case IValueMeta.TYPE_INTEGER:
          data = resultSet.getLong(index + 1);
          break;
        case IValueMeta.TYPE_STRING:
          if (isStorageBinaryString()) {
            data = resultSet.getBytes(index + 1);
          } else {
            data = resultSet.getString(index + 1);
          }
          break;
        case IValueMeta.TYPE_BINARY:
          data = getBinaryFromResultSet(resultSet, index + 1);
          break;

        case IValueMeta.TYPE_DATE:
          if (getPrecision() != 1 && iDatabase.isSupportsTimeStampToDateConversion()) {
            data = resultSet.getTimestamp(index + 1);
            break; // Timestamp extends java.util.Date
          } else {
            data = resultSet.getDate(index + 1);
            break;
          }
        default:
          throw new HopDatabaseException(
              BaseMessages.getString(
                  PKG,
                  "ValueMeta.Exception.NoResultSetReader",
                  Integer.toString(index + 1),
                  getName(),
                  getTypeDesc()));
      }
      if (resultSet.wasNull()) {
        data = null;
      }
      return data;
    } catch (SQLException e) {
      throw new HopDatabaseException(
          "Unable to get value '" + toStringMeta() + "' from database resultset, index " + index,
          e);
    }
  }

  /**
   * Reads a binary column the way the JDBC specification defines it.
   *
   * <p>Hop has one binary value type, so BINARY, VARBINARY, LONGVARBINARY and BLOB all arrive here
   * as {@link IValueMeta#TYPE_BINARY} and the JDBC type they came from is the only thing left that
   * says how to fetch them. The specification maps BLOB to {@code java.sql.Blob} and the other
   * three to {@code byte[]}, so asking for a Blob is right for exactly one of the four.
   *
   * <p>This used to be decided by {@code isSupportsGetBlob()}, a per-connection flag, which meant a
   * VARBINARY column was fetched as a Blob on every dialect that did not opt out. Drivers that
   * follow the specification refuse that conversion outright: SAP HANA answers "Cannot convert SQL
   * type VARBINARY to Java type java.sql.Blob" (issue #8207). A driver that really cannot serve a
   * Blob says so with a value binding of its own, which is consulted before this method is ever
   * reached. No dialect Hop ships needs one: DB2, the one dialect that recorded a reason for the
   * flag, was looking at this same defect, and a current DB2 driver serves a real BLOB column
   * without complaint.
   *
   * <p>An unknown original type means the value metadata did not come from a result set, so there
   * is nothing to say the column is a BLOB, and {@code getBytes()} is the wider of the two getters.
   *
   * @param resultSet the result set to read from
   * @param index the 1-based column index
   */
  private byte[] getBinaryFromResultSet(ResultSet resultSet, int index) throws SQLException {
    if (getOriginalColumnType() != Types.BLOB) {
      return resultSet.getBytes(index);
    }
    Blob blob = resultSet.getBlob(index);
    if (blob == null) {
      return null;
    }
    return blob.getBytes(1L, (int) blob.length());
  }

  @Override
  public void setPreparedStatementValue(
      DatabaseMeta databaseMeta, PreparedStatement preparedStatement, int index, Object data)
      throws HopDatabaseException {
    try {
      switch (getType()) {
        case IValueMeta.TYPE_NUMBER:
          if (!isNull(data)) {
            double num = getNumber(data);
            if (databaseMeta.supportsFloatRoundingOnUpdate() && getPrecision() >= 0) {
              num = Const.round(num, getPrecision());
            }
            preparedStatement.setDouble(index, num);
          } else {
            preparedStatement.setNull(index, Types.DOUBLE);
          }
          break;
        case IValueMeta.TYPE_INTEGER:
          if (!isNull(data)) {
            if (databaseMeta.supportsSetLong()) {
              preparedStatement.setLong(index, getInteger(data));
            } else {
              double d = getNumber(data);
              if (databaseMeta.supportsFloatRoundingOnUpdate() && getPrecision() >= 0) {
                preparedStatement.setDouble(index, d);
              } else {
                preparedStatement.setDouble(index, Const.round(d, getPrecision()));
              }
            }
          } else {
            preparedStatement.setNull(index, Types.INTEGER);
          }
          break;
        case IValueMeta.TYPE_STRING:
          if (!isNull(data)) {
            if (getLength() == DatabaseMeta.CLOB_LENGTH) {
              setLength(databaseMeta.getMaxTextFieldLength());
            }

            if (getLength() <= databaseMeta.getMaxTextFieldLength()) {
              preparedStatement.setString(index, getString(data));
            } else {
              String string = getString(data);

              int maxFieldLength = databaseMeta.getMaxTextFieldLength();
              int len = string.length();

              // Take the last maximum length in characters of the string.
              int begin = Math.max(len - maxFieldLength, 0);
              if (begin > 0) {
                // Truncate string if it exceeds database maximum string field length
                LogChannel.GENERAL.logMinimal(
                    String.format(
                        "Truncating %d symbols of original message in '%s' field",
                        begin, getName()));
                string = string.substring(begin);
              }

              if (databaseMeta.supportsSetCharacterStream()) {
                preparedStatement.setCharacterStream(
                    index, new StringReader(string), string.length());
              } else {
                preparedStatement.setString(index, string);
              }
            }
          } else {
            preparedStatement.setNull(index, Types.VARCHAR);
          }
          break;
        case IValueMeta.TYPE_DATE:
          JdbcDateValues.write(
              databaseMeta.getIDatabase(), this, preparedStatement, index, data, true);
          break;
        case IValueMeta.TYPE_BOOLEAN:
          if (databaseMeta.supportsBooleanDataType()) {
            if (!isNull(data)) {
              preparedStatement.setBoolean(index, getBoolean(data));
            } else {
              preparedStatement.setNull(index, Types.BOOLEAN);
            }
          } else {
            if (!isNull(data)) {
              preparedStatement.setString(index, getBoolean(data) ? "Y" : "N");
            } else {
              preparedStatement.setNull(index, Types.CHAR);
            }
          }
          break;
        case IValueMeta.TYPE_BIGNUMBER:
          if (!isNull(data)) {
            preparedStatement.setBigDecimal(index, getBigNumber(data));
          } else {
            preparedStatement.setNull(index, Types.DECIMAL);
          }
          break;
        case IValueMeta.TYPE_BINARY:
          if (!isNull(data)) {
            preparedStatement.setBytes(index, getBinary(data));
          } else {
            preparedStatement.setNull(index, Types.BINARY);
          }
          break;
        default:
          // placeholder
          preparedStatement.setNull(index, Types.VARCHAR);
          break;
      }
    } catch (Exception e) {
      throw new HopDatabaseException(
          "Error setting value #" + index + " [" + toStringMeta() + "] on prepared statement", e);
    }
  }

  @Override
  public Object getNativeDataType(Object object) throws HopValueException {
    return switch (getStorageType()) {
      case STORAGE_TYPE_BINARY_STRING -> convertBinaryStringToNativeType((byte[]) object);
      case STORAGE_TYPE_INDEXED -> index[(Integer) object];
      default -> object;
    };
  }

  @Override
  public String getDatabaseColumnTypeDefinition(
      IDatabase iDatabase,
      String tk,
      String pk,
      boolean useAutoIncrement,
      boolean addFieldName,
      boolean addCr) {
    return null; // No default suggestions...
  }

  protected int getQuotesBeforeSymbol(String df, String symbols) {
    int quotes = 0;
    int stopPos = df.indexOf(symbols);
    if (stopPos > 0) {
      int curPos = -1;
      do {
        curPos = df.indexOf("'", curPos + 1);
        if (curPos >= 0 && curPos < stopPos) {
          quotes++;
        }
      } while (curPos >= 0 && curPos < stopPos);
    }
    return quotes;
  }

  @Override
  @JsonIgnore
  public Class<?> getNativeDataTypeClass() throws HopValueException {
    // Not implemented for base class
    throw new HopValueException(getTypeDesc() + " does not implement this method");
  }

  @Override
  public void storeMetaInJson(JSONObject jValue) throws HopException {
    jValue.put("name", getName());
    jValue.put("type", getType());
    jValue.put(CONST_LENGTH, getLength());
    jValue.put(CONST_PRECISION, getPrecision());
    jValue.put("conversionMask", getConversionMask());
    // The rest of the field's settings: where it comes from and how its values are written, read
    // and compared.
    jValue.put(JSON_ORIGIN, getOrigin());
    jValue.put(JSON_COMMENTS, getComments());
    jValue.put(JSON_ROUNDING_TYPE, getRoundingType());
    jValue.put(JSON_TRIM_TYPE, (long) getTrimType());
    jValue.put(JSON_DATE_FORMAT_LENIENT, isDateFormatLenient());
    jValue.put(JSON_STRING_ENCODING, getStringEncoding());
    jValue.put(JSON_CASE_INSENSITIVE, isCaseInsensitive());
    jValue.put(JSON_COLLATOR_DISABLED, isCollatorDisabled());
    jValue.put(JSON_COLLATOR_STRENGTH, (long) getCollatorStrength());

    // The settings below start out as the regional settings of the JVM that creates the field.
    // JSON row metadata is read on another machine (the Beam and Spark workers), which must use
    // its own regional settings for a field nobody configured. So only a value that differs from
    // this JVM's default is written: one somebody set. A setting deliberately equal to this
    // JVM's default can't be told apart and is left to the reader as well.
    putIfNotDefault(
        jValue, JSON_DECIMAL_SYMBOL, getDecimalSymbol(), "" + Const.getDefaultDecimalSeparator());
    putIfNotDefault(
        jValue,
        JSON_GROUPING_SYMBOL,
        getGroupingSymbol(),
        "" + Const.getDefaultGroupingSeparator());
    putIfNotDefault(
        jValue, JSON_CURRENCY_SYMBOL, getCurrencySymbol(), Const.getDefaultCurrencySymbol());
    Locale formatLocale = Locale.getDefault(Locale.Category.FORMAT);
    if (getDateFormatLocale() != null && !getDateFormatLocale().equals(formatLocale)) {
      jValue.put(JSON_DATE_FORMAT_LOCALE, getDateFormatLocale().toLanguageTag());
    }
    if (getDateFormatTimeZone() != null
        && !getDateFormatTimeZone().getID().equals(TimeZone.getDefault().getID())) {
      jValue.put(JSON_DATE_FORMAT_TIME_ZONE, getDateFormatTimeZone().getID());
    }
    if (getCollatorLocale() != null && !getCollatorLocale().equals(formatLocale)) {
      jValue.put(JSON_COLLATOR_LOCALE, getCollatorLocale().toLanguageTag());
    }
    if (isLenientStringToNumber() != defaultLenientStringToNumber()) {
      jValue.put(JSON_LENIENT_STRING_TO_NUMBER, isLenientStringToNumber());
    }
    jValue.put(JSON_SORTED_DESCENDING, isSortedDescending());
    jValue.put(JSON_OUTPUT_PADDING, isOutputPaddingEnabled());
  }

  @Override
  public void loadMetaFromJson(JSONObject jValue) {
    long length = (long) jValue.get(CONST_LENGTH);
    setLength((int) length);
    long precision = (long) jValue.get(CONST_PRECISION);
    setPrecision((int) precision);
    String conversionMask = (String) jValue.get("conversionMask");
    setConversionMask(conversionMask);

    // JSON written by older versions has none of the keys below: the defaults stay.
    //
    if (jValue.containsKey(JSON_ORIGIN)) {
      setOrigin((String) jValue.get(JSON_ORIGIN));
    }
    if (jValue.containsKey(JSON_COMMENTS)) {
      setComments((String) jValue.get(JSON_COMMENTS));
    }
    if (jValue.containsKey(JSON_DECIMAL_SYMBOL)) {
      setDecimalSymbol((String) jValue.get(JSON_DECIMAL_SYMBOL));
    }
    if (jValue.containsKey(JSON_GROUPING_SYMBOL)) {
      setGroupingSymbol((String) jValue.get(JSON_GROUPING_SYMBOL));
    }
    if (jValue.containsKey(JSON_CURRENCY_SYMBOL)) {
      setCurrencySymbol((String) jValue.get(JSON_CURRENCY_SYMBOL));
    }
    if (jValue.containsKey(JSON_ROUNDING_TYPE)) {
      setRoundingType((String) jValue.get(JSON_ROUNDING_TYPE));
    }
    if (jValue.get(JSON_TRIM_TYPE) instanceof Long trim) {
      setTrimType(trim.intValue());
    }
    if (jValue.get(JSON_DATE_FORMAT_LENIENT) instanceof Boolean lenient) {
      setDateFormatLenient(lenient);
    }
    if (jValue.get(JSON_DATE_FORMAT_LOCALE) instanceof String locale) {
      setDateFormatLocale(Locale.forLanguageTag(locale));
    }
    if (jValue.get(JSON_DATE_FORMAT_TIME_ZONE) instanceof String timeZone) {
      setDateFormatTimeZone(TimeZone.getTimeZone(timeZone));
    }
    if (jValue.get(JSON_LENIENT_STRING_TO_NUMBER) instanceof Boolean lenient) {
      setLenientStringToNumber(lenient);
    }
    if (jValue.containsKey(JSON_STRING_ENCODING)) {
      setStringEncoding((String) jValue.get(JSON_STRING_ENCODING));
    }
    if (jValue.get(JSON_CASE_INSENSITIVE) instanceof Boolean caseInsensitive) {
      setCaseInsensitive(caseInsensitive);
    }
    if (jValue.get(JSON_COLLATOR_DISABLED) instanceof Boolean collatorOff) {
      setCollatorDisabled(collatorOff);
    }
    // The locale creates the collator, the strength is set on it: locale first.
    if (jValue.get(JSON_COLLATOR_LOCALE) instanceof String locale) {
      setCollatorLocale(Locale.forLanguageTag(locale));
    }
    if (jValue.get(JSON_COLLATOR_STRENGTH) instanceof Long strength) {
      setCollatorStrength(strength.intValue());
    }
    if (jValue.get(JSON_SORTED_DESCENDING) instanceof Boolean descending) {
      setSortedDescending(descending);
    }
    if (jValue.get(JSON_OUTPUT_PADDING) instanceof Boolean padding) {
      setOutputPaddingEnabled(padding);
    }
  }

  private static void putIfNotDefault(
      JSONObject jValue, String key, String value, String jvmDefault) {
    if (!Objects.equals(value, jvmDefault)) {
      jValue.put(key, value);
    }
  }

  private static boolean defaultLenientStringToNumber() {
    return convertStringToBoolean(
        Const.NVL(System.getProperty(Const.HOP_LENIENT_STRING_TO_NUMBER_CONVERSION, "N"), "N"));
  }

  public static final class TrimTypeCodeConverter implements IIntCodeConverter {
    public TrimTypeCodeConverter() {
      // Don't do anything
    }

    @Override
    public String getCode(int type) {
      return TrimType.lookupType(type).getCode();
    }

    @Override
    public int getType(String code) {
      return TrimType.lookupCode(code).getType();
    }
  }

  public static final class ValueTypeCodeConverter implements IIntCodeConverter {
    public ValueTypeCodeConverter() {
      // Don't do anything
    }

    @Override
    public String getCode(int type) {
      return ValueMetaFactory.getValueMetaName(type);
    }

    @Override
    public int getType(String code) {
      return ValueMetaFactory.getIdForValueMeta(code);
    }
  }
}
