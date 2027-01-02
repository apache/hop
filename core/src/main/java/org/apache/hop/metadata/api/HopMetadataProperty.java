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

package org.apache.hop.metadata.api;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import org.apache.hop.core.injection.DefaultInjectionTypeConverter;
import org.apache.hop.core.injection.InjectionTypeConverter;

/** A field which is painted with this annotation is picked up by the Hop Metadata serializers */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.FIELD, ElementType.METHOD})
public @interface HopMetadataProperty {
  /**
   * The optional key to store this metadata property under. By the default the name of the field is
   * taken.
   *
   * @return The key. It should be unique in the parent class.
   */
  String key() default "";

  /**
   * Optional JSON-only alternate key for a String property previously stored as an int. A string
   * that parses as a signed 32-bit integer after trimming is written as a number under {@link
   * #key()}; other values, including null, are written under this alternate key instead. Both keys
   * are read as strings (or null), with the alternate key taking precedence regardless of order.
   */
  String jsonNonIntegerKey() default "";

  /**
   * @return Set to true if you want this String field to be stored as a password: encoded or
   *     obfuscated
   */
  boolean password() default false;

  /**
   * @return true if this object should be stored as a name reference because it is a HopMetadata
   *     class or implements IHasName. For the IHasName scenario, make sure to provide the name of
   *     the list to look up the actual value in when de-serializing.
   */
  boolean storeWithName() default false;

  /**
   * Store a list as a JSON string so older metadata readers can safely ignore the property. The
   * JSON reader still accepts a native array for this property.
   */
  boolean storeListAsJsonString() default false;

  /**
   * For enums: store and retrieve this value not with the name of the enum but with a "code"
   * property. Make sure your enum implements {@link IEnumHasCode} and has method getCode() to
   * recognize it.
   *
   * @return True if you want to store the value of an enum by its code instead its name.
   */
  boolean storeWithCode() default false;

  /**
   * @return The group key. In case this is a list use this key to encapsulate the list/array.
   */
  String groupKey() default "";

  /**
   * @return The default value to return for a non-existing boolean value
   */
  boolean defaultBoolean() default false;

  /** What is the name of the enum to pick in case the code in the metadata can't be found? * */
  String enumNameWhenNotFound() default "";

  /**
   * @return Prevents the item from being serialized or inflated. Default value: false
   */
  boolean isExcludedFromSerialization() default false;

  /**
   * @return Prevents the item to be considered in injection. Default value: false
   */
  boolean isExcludedFromInjection() default false;

  /**
   * @return The metadata key for this property. Don't specify any key if you want this to be the
   *     same as key();
   */
  String injectionKey() default "";

  /**
   * @return The metadata description for this property. (i18n)
   */
  String injectionKeyDescription() default "";

  /**
   * Optional prefix applied to descendant injection keys and injection group keys. Use this when
   * the same nested type is referenced more than once (for example input and output mappings) so
   * that metadata injection keys stay unique. Does not affect serialization {@link #key()} / {@link
   * #groupKey()}. Default empty: current behavior.
   *
   * @return the prefix for descendant injection keys, or empty
   */
  String injectionKeyPrefix() default "";

  /**
   * @return The metadata group key to which this property belongs. Don't specify any key if you
   *     want this to be the same as key();
   */
  String injectionGroupKey() default "";

  /**
   * @return A description of the metadata group key to which this property belongs. (i18n)
   */
  String injectionGroupDescription() default "";

  /**
   * A description of the field. Right now this is used only for metadata injection purposes
   *
   * @return The description of the property
   * @deprecated Not used anywhere anymore.
   */
  @Deprecated(since = "2.18.0")
  String description() default "";

  /**
   * @return The class to instantiate to convert metadata properly for this property (dates,
   *     numbers, ...)
   */
  Class<? extends InjectionTypeConverter> injectionConverter() default
      DefaultInjectionTypeConverter.class;

  /**
   * @return true to store metadata inline with the parent metadata, not in a sub-element.
   */
  boolean inline() default false;

  /**
   * Reads old format XML where a list of values is stored inline. XML like the following needs to
   * be turned into 3 KeyValue pairs:
   *
   * <p>{@code <parent> <key>k1</key><value>v1</value> <key>k2</key><value>v2</value>
   * <key>k3</key><value>v3</value> </parent> }
   *
   * <p>In this scenario we would specify the tags "key" and "value" to populate the list correctly.
   *
   * @return The tags to put inline
   */
  String[] inlineListTags() default {};

  /**
   * For metadata injection: if you want to convert an integer to a code (and vice-versa)
   *
   * @return The integer-to-string converter
   */
  Class<? extends IIntCodeConverter> intCodeConverter() default IIntCodeConverter.None.class;

  /**
   * For metadata injection: if you want to convert a String (XML, JSON, ...) to an object
   *
   * @return The string-to-object converter
   */
  Class<? extends IStringObjectConverter> injectionStringObjectConverter() default
      IStringObjectConverter.None.class;

  /**
   * A HopMetadataPropertyType provides information about the purpose of a HopMetadataProperty.
   *
   * @return the type of metadata this property represents.
   */
  HopMetadataPropertyType hopMetadataPropertyType() default HopMetadataPropertyType.NONE;

  /**
   * Optional naming-scheme type code for this String field ({@code hop-field}, {@code
   * hop-transform}, {@code dv-hub}, …). Empty means the field is not a name to validate. Does not
   * replace {@link #hopMetadataPropertyType()}.
   */
  String namingSchemeType() default "";

  /**
   * When serializing common objects sometimes we don't want to serialize every field. In this
   * scenario you can specify the fields to serialize.
   *
   * @return The names of the fields of the class to serialize.
   */
  String[] serializeOnly() default {};

  /**
   * If you have a String that needs to be encoded in the XML or JSON to be serialized safely, you
   * can specify an encoder. For example, you can encode to Base64.
   *
   * @return The string encoder to use for this property.
   */
  Class<? extends IStringEncoder> stringEncoder() default EmptyStringEncoder.class;

  /**
   * You can use this if you're inheriting a bunch of fields you don't need.
   *
   * @return the keys to hide from serialization and metadata injection.
   */
  String[] childKeysToIgnore() default {};

  String mapKeyWrapper() default "";

  String mapValueWrapper() default "";

  /**
   * @return The class to use when de-serializing map keys.
   */
  Class<?> mapKeyClass() default String.class;

  /**
   * @return The class to use when de-serializing map values.
   */
  Class<?> mapValueClass() default Object.class;

  /**
   * To store a map as a list, we need to indicate which one of the fields in the value class can
   * serve as the key for the map.
   *
   * @return The name of the field to use as the key in the map.
   */
  String storeMapAsList() default "";

  /**
   * @return The name of the List field to look up the value(s) in matching the name. See also:
   *     storeWithName()
   */
  String lookupInList() default "";

  /**
   * @return You can specify the list class for annotated setter methods that accept a list.
   */
  Class<?> listItemClass() default Object.class;
}
