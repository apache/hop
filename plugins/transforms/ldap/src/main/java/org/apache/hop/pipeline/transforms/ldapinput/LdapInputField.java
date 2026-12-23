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
package org.apache.hop.pipeline.transforms.ldapinput;

import java.util.HashSet;
import lombok.Getter;
import lombok.Setter;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaBase;
import org.apache.hop.core.row.value.ValueMetaFactory;
import org.apache.hop.core.util.Utils;
import org.apache.hop.i18n.BaseMessages;
import org.apache.hop.metadata.api.HopMetadataProperty;

/** Describes an LDAP Input */
@Getter
@Setter
public class LdapInputField implements Cloneable {
  private static final Class<?> PKG = LdapInputMeta.class;

  public static final String ATTRIBUTE_OBJECT_SID = "objectSid";

  public static final int FETCH_ATTRIBUTE_AS_STRING = 0;
  public static final int FETCH_ATTRIBUTE_AS_BINARY = 1;

  public static final String[] FetchAttributeAsCode = {"string", "binary"};

  public static final String[] FetchAttributeAsDesc = {
    BaseMessages.getString(PKG, "LdapInputField.FetchAttributeAs.String"),
    BaseMessages.getString(PKG, "LdapInputField.FetchAttributeAs.Binary")
  };

  public static final int TYPE_TRIM_NONE = 0;
  public static final int TYPE_TRIM_LEFT = 1;
  public static final int TYPE_TRIM_RIGHT = 2;
  public static final int TYPE_TRIM_BOTH = 3;

  public static final String[] trimTypeCode = {"none", "left", "right", "both"};

  public static final String[] trimTypeDesc = {
    BaseMessages.getString(PKG, "LdapInputField.TrimType.None"),
    BaseMessages.getString(PKG, "LdapInputField.TrimType.Left"),
    BaseMessages.getString(PKG, "LdapInputField.TrimType.Right"),
    BaseMessages.getString(PKG, "LdapInputField.TrimType.Both")
  };

  @HopMetadataProperty private String name;

  @HopMetadataProperty private String attribute;

  @HopMetadataProperty(
      key = "attribute_fetch_as",
      intCodeConverter = LdapInputFetchAttributeAsConverter.class)
  private int fetchAttributeAs;

  @HopMetadataProperty(intCodeConverter = ValueMetaBase.ValueTypeCodeConverter.class)
  private int type;

  @HopMetadataProperty private int length;

  @HopMetadataProperty private String format;

  @HopMetadataProperty(
      key = "trim_type",
      intCodeConverter = ValueMetaBase.TrimTypeCodeConverter.class)
  private int trimtype;

  @HopMetadataProperty private int precision;

  @HopMetadataProperty(key = "currency")
  private String currencySymbol;

  @HopMetadataProperty(key = "decimal")
  private String decimalSymbol;

  @HopMetadataProperty(key = "group")
  private String groupSymbol;

  @HopMetadataProperty(key = "repeat")
  private boolean repeat;

  private String realAttribute;
  private boolean objectSid;

  @HopMetadataProperty(key = "sorted_key")
  private boolean sortedKey;

  private String[] samples;

  public static HashSet<String> binaryAttributes;

  public LdapInputField(String fieldname) {
    this.name = fieldname;
    this.attribute = "";
    this.length = -1;
    this.fetchAttributeAs = FETCH_ATTRIBUTE_AS_STRING;
    this.type = IValueMeta.TYPE_STRING;
    this.format = "";
    this.trimtype = TYPE_TRIM_NONE;
    this.groupSymbol = "";
    this.decimalSymbol = "";
    this.currencySymbol = "";
    this.precision = -1;
    this.repeat = false;
    this.realAttribute = "";
    this.sortedKey = false;
  }

  public LdapInputField() {
    this(null);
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

  public static final int getFetchAttributeAsByCode(String tt) {
    if (tt == null) {
      return 0;
    }

    for (int i = 0; i < FetchAttributeAsCode.length; i++) {
      if (FetchAttributeAsCode[i].equalsIgnoreCase(tt)) {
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
    return 0;
  }

  public static final int getFetchAttributeAsByDesc(String tt) {
    if (tt == null) {
      return 0;
    }

    for (int i = 0; i < FetchAttributeAsDesc.length; i++) {
      if (FetchAttributeAsDesc[i].equalsIgnoreCase(tt)) {
        return i;
      }
    }
    return 0;
  }

  public static final String getTrimTypeCode(int i) {
    if (i < 0 || i >= trimTypeCode.length) {
      return trimTypeCode[0];
    }
    return trimTypeCode[i];
  }

  public static final String getFetchAttributeAsCode(int i) {
    if (i < 0 || i >= FetchAttributeAsCode.length) {
      return FetchAttributeAsCode[0];
    }
    return FetchAttributeAsCode[i];
  }

  public static final String getTrimTypeDesc(int i) {
    if (i < 0 || i >= trimTypeDesc.length) {
      return trimTypeDesc[0];
    }
    return trimTypeDesc[i];
  }

  public static final String getFetchAttributeAsDesc(int i) {
    if (i < 0 || i >= FetchAttributeAsDesc.length) {
      return FetchAttributeAsDesc[0];
    }
    return FetchAttributeAsDesc[i];
  }

  @Override
  public Object clone() {
    try {
      LdapInputField retval = (LdapInputField) super.clone();

      return retval;
    } catch (CloneNotSupportedException e) {
      // This class implements Cloneable, so this can not happen
      throw new IllegalStateException(e);
    }
  }

  public int getLength() {
    return length;
  }

  public void setLength(int length) {
    this.length = length;
  }

  public String getName() {
    return name;
  }

  public String getAttribute() {
    return attribute;
  }

  public void setAttribute(String fieldattribute) {
    this.attribute = fieldattribute;
  }

  public void setName(String fieldname) {
    this.name = fieldname;
  }

  public int getType() {
    return type;
  }

  public int getReturnType() {
    return fetchAttributeAs;
  }

  public String getTypeDesc() {
    return ValueMetaFactory.getValueMetaName(type);
  }

  public void setType(int type) {
    this.type = type;
  }

  public String getFormat() {
    return format;
  }

  public void setFormat(String format) {
    this.format = format;
  }

  public void setSamples(String[] samples) {
    this.samples = samples;
  }

  public String[] getSamples() {
    return samples;
  }

  public int getTrimType() {
    return trimtype;
  }

  public String getTrimTypeCode() {
    return getTrimTypeCode(trimtype);
  }

  public String getFetchAttributeAsCode() {
    return getFetchAttributeAsCode(fetchAttributeAs);
  }

  public String getTrimTypeDesc() {
    return getTrimTypeDesc(trimtype);
  }

  public String getFetchAttributeAsDesc() {
    return getFetchAttributeAsDesc(fetchAttributeAs);
  }

  public void setTrimType(int trimtype) {
    this.trimtype = trimtype;
  }

  /**
   * Setter for metadata serialization - matches field name trimtype
   *
   * @param trimtype The trim type value to set
   */
  public void setTrimtype(int trimtype) {
    this.trimtype = trimtype;
  }

  /**
   * Getter for metadata serialization - matches field name trimtype
   *
   * @return The trim type value
   */
  public int getTrimtype() {
    return trimtype;
  }

  public boolean isSortedKey() {
    return sortedKey;
  }

  public void setSortedKey(boolean value) {
    this.sortedKey = value;
  }

  public void setFetchAttributeAs(int fetchAttributeAs) {
    this.fetchAttributeAs = fetchAttributeAs;
  }

  public String getGroupSymbol() {
    return groupSymbol;
  }

  public void setGroupSymbol(String groupSymbol) {
    this.groupSymbol = groupSymbol;
  }

  public String getDecimalSymbol() {
    return decimalSymbol;
  }

  public void setDecimalSymbol(String decimalSymbol) {
    this.decimalSymbol = decimalSymbol;
  }

  public String getCurrencySymbol() {
    return currencySymbol;
  }

  public void setCurrencySymbol(String currencySymbol) {
    this.currencySymbol = currencySymbol;
  }

  public int getPrecision() {
    return precision;
  }

  public void setPrecision(int precision) {
    this.precision = precision;
  }

  public boolean isRepeat() {
    return repeat;
  }

  //  public void setRepeated(boolean repeat) {
  //    this.repeat = repeat;
  //  }

  /**
   * Setter for metadata serialization - matches field name repeat
   *
   * @param repeat The repeat value to set
   */
  public void setRepeat(boolean repeat) {
    this.repeat = repeat;
  }

  /**
   * Getter for metadata serialization - matches field name repeat
   *
   * @return The repeat value
   */
  public boolean getRepeat() {
    return repeat;
  }

  public void flipRepeated() {
    repeat = !repeat;
  }

  public String getRealAttribute() {
    return this.realAttribute;
  }

  public void setRealAttribute(String realfieldattribute) {
    this.realAttribute = realfieldattribute;
    if (!Utils.isEmpty(realfieldattribute) && realfieldattribute.equals(ATTRIBUTE_OBJECT_SID)) {
      this.objectSid = true;
    }
  }

  public boolean isObjectSid() {
    return this.objectSid;
  }

  static {
    binaryAttributes = new HashSet<>();
    binaryAttributes.add("photo");
    binaryAttributes.add("personalSignature");
    binaryAttributes.add("audio");
    binaryAttributes.add("jpegPhoto");
    binaryAttributes.add("javaSerializedData");
    binaryAttributes.add("thumbnailPhoto");
    binaryAttributes.add("thumbnailLogo");
    binaryAttributes.add("userPassword");
    binaryAttributes.add("userCertificate");
    binaryAttributes.add("cACertificate");
    binaryAttributes.add("authorityRevocationList");
    binaryAttributes.add("certificateRevocationList");
    binaryAttributes.add("crossCertificatePair");
    binaryAttributes.add("x500UniqueIdentifier");
    binaryAttributes.add(ATTRIBUTE_OBJECT_SID);
    binaryAttributes.add("objectGUID");
    binaryAttributes.add("GUID");
  }
}
