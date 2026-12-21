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

package org.apache.hop.core.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.text.ParsePosition;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Random;
import java.util.TimeZone;
import org.apache.hop.core.HopClientEnvironment;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IValueMeta;
import org.apache.hop.core.row.value.ValueMetaDate;
import org.apache.hop.core.row.value.ValueMetaInteger;
import org.apache.hop.core.row.value.ValueMetaNumber;
import org.apache.hop.core.row.value.ValueMetaString;
import org.apache.hop.core.row.value.ValueMetaTimestamp;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Whenever {@link FastValueParser} converts text, the value must be exactly what {@link
 * IValueMeta#convertDataFromString(String, IValueMeta, String, String, int)} or {@link
 * SimpleDateFormat#parse(String, ParsePosition)} gives, in any default locale and time zone.
 */
class FastValueParserTest {

  private static final Locale[] LOCALES = {
    Locale.US,
    Locale.GERMANY,
    Locale.FRANCE,
    Locale.forLanguageTag("sv-SE"),
    Locale.forLanguageTag("ar-EG"),
    Locale.forLanguageTag("fa-IR"),
    Locale.forLanguageTag("th-TH"),
    Locale.forLanguageTag("th-TH-u-nu-thai"),
    Locale.forLanguageTag("ja-JP-u-ca-japanese"),
    Locale.forLanguageTag("hi-IN"),
    Locale.forLanguageTag("de-CH")
  };

  private static final String[] ZONES = {
    "UTC",
    "Europe/Brussels",
    "America/New_York",
    "America/Sao_Paulo",
    "Asia/Kolkata",
    "Pacific/Apia",
    "Australia/Lord_Howe"
  };

  private Locale savedLocale;
  private TimeZone savedZone;

  @BeforeAll
  static void setUpOnce() throws HopException {
    HopClientEnvironment.init();
  }

  @BeforeEach
  void saveDefaults() {
    savedLocale = Locale.getDefault();
    savedZone = TimeZone.getDefault();
  }

  @AfterEach
  void restoreDefaults() {
    Locale.setDefault(savedLocale);
    TimeZone.setDefault(savedZone);
  }

  /** The value of the slow path, or the exception it throws. */
  private static Object slow(IValueMeta target, IValueMeta source, String text) {
    try {
      return target.convertDataFromString(text, source, null, null, IValueMeta.TRIM_TYPE_NONE);
    } catch (Exception e) {
      return e;
    }
  }

  /** Checks one text: the fast value, when there is one, equals the slow value. */
  private static boolean check(
      FastValueParser fast, IValueMeta target, IValueMeta source, String text) {
    if (fast == null) {
      return false;
    }
    Object value = fast.parse(text);
    if (value == null) {
      return false;
    }
    Object expected = slow(target, source, text);
    if (expected instanceof Date date && value instanceof Date parsed) {
      assertEquals(date.getTime(), parsed.getTime(), "text " + text);
      assertEquals(Date.class, parsed.getClass());
    } else {
      // Double.equals tells 0.0 and -0.0 apart
      assertEquals(expected, value, "text " + text);
    }
    return true;
  }

  private static ValueMetaString source(String mask) {
    ValueMetaString source = new ValueMetaString("source");
    source.setConversionMask(mask);
    return source;
  }

  private static List<String> numberTexts(Random random) {
    List<String> texts =
        new ArrayList<>(
            List.of(
                "0",
                "-0",
                "0.0",
                "-0.0",
                "-0.000",
                "00012.50",
                ".5",
                "-.5",
                "5.",
                "-",
                ".",
                "",
                " 1",
                "1 ",
                "+1",
                "1e5",
                "1E5",
                "1,5",
                "1.5",
                "1.234,5",
                "1,234.5",
                "12.5.1",
                "999999999999999999",
                "9999999999999999999",
                "-999999999999999999",
                "123456789012345678",
                "0.000000000000000001",
                "1234567890.12345678",
                "\u22125",
                "\u20135",
                "NaN",
                "Infinity",
                "٣"));
    for (int i = 0; i < 20_000; i++) {
      switch (i % 5) {
        case 0 -> texts.add(Long.toString(random.nextLong() >> random.nextInt(64)));
        case 1 -> texts.add(String.format(Locale.ROOT, "%.2f", random.nextDouble() * 2e6 - 1e6));
        case 2 -> texts.add(Double.toString(random.nextDouble() * 1000));
        case 3 ->
            texts.add(
                String.format(Locale.ROOT, "%.8f", random.nextDouble() * 200 - 100)
                    .replace('.', ','));
        default -> texts.add(Long.toString(random.nextInt(1_000_000)) + "." + random.nextInt(99));
      }
    }
    return texts;
  }

  @Test
  void integersMatchTheSlowPath() {
    Random random = new Random(1);
    List<String> texts = numberTexts(random);
    for (Locale locale : LOCALES) {
      Locale.setDefault(locale);
      for (String mask : new String[] {null, "#", "0", "#,##0", "#;(#)", "#.##"}) {
        for (boolean lenient : new boolean[] {false, true}) {
          ValueMetaInteger target = new ValueMetaInteger("i");
          target.setConversionMask(mask);
          ValueMetaString source = source(mask);
          source.setLenientStringToNumber(lenient);
          FastValueParser fast = FastValueParser.forConversion(target, source);
          int done = 0;
          for (String text : texts) {
            if (check(fast, target, source, text)) {
              done++;
            }
          }
          if (locale.equals(Locale.US) && !"#;(#)".equals(mask)) {
            assertTrue(done > texts.size() / 10, "fast path used for " + mask + ": " + done);
          }
        }
      }
    }
  }

  @Test
  void numbersMatchTheSlowPath() {
    Random random = new Random(2);
    List<String> texts = numberTexts(random);
    for (Locale locale : LOCALES) {
      Locale.setDefault(locale);
      for (String mask : new String[] {null, "#.##", "#", "0.00", "#,##0.###", "#%", "0.###E0"}) {
        for (String decimal : new String[] {null, ".", ","}) {
          for (boolean lenient : new boolean[] {false, true}) {
            ValueMetaNumber target = new ValueMetaNumber("n");
            target.setConversionMask(mask);
            ValueMetaString source = source(mask);
            source.setDecimalSymbol(decimal);
            source.setGroupingSymbol(",".equals(decimal) ? "." : null);
            source.setLenientStringToNumber(lenient);
            FastValueParser fast = FastValueParser.forConversion(target, source);
            int done = 0;
            for (String text : texts) {
              if (check(fast, target, source, text)) {
                done++;
              }
            }
            if (locale.equals(Locale.US) && "#.##".equals(mask) && !",".equals(decimal)) {
              assertTrue(done > texts.size() / 2, "fast path used for " + decimal + ": " + done);
            }
          }
        }
      }
    }
  }

  private static List<String> dateTexts(Random random, String mask) {
    List<String> texts = new ArrayList<>();
    SimpleDateFormat format = new SimpleDateFormat(mask, Locale.ROOT);
    format.setTimeZone(TimeZone.getTimeZone("UTC"));
    for (int i = 0; i < 3_000; i++) {
      double years = i % 4 == 0 ? random.nextDouble() * 12_000 - 2_000 : random.nextDouble() * 200;
      String text = format.format(new Date((long) ((years - 70) * 365.2425 * 86_400_000L)));
      texts.add(text);
      // the fields of each date one by one out of range or out of shape
      char[] chars = text.toCharArray();
      int at = random.nextInt(chars.length);
      chars[at] = (char) ('0' + random.nextInt(10));
      texts.add(new String(chars));
      chars[at] = "9 -x/:".charAt(random.nextInt(6));
      texts.add(new String(chars));
    }
    for (String text :
        new String[] {
          "2026-02-29",
          "2024-02-29",
          "1900-02-29",
          "2000-02-29",
          "2026-13-01",
          "2026-00-10",
          "2026-04-31",
          "2026-12-32",
          "1599-12-31",
          "1600-01-01",
          "9999-12-31",
          "2026-8-21",
          "2026-08-21 ",
          " 2026-08-21",
          "2026-08-21x",
          "20260821",
          "2026-03-29 02:30:00.000",
          "2026-03-29 01:59:59.999",
          "2026-03-29 03:00:00.000",
          "2026-10-25 02:30:00.000",
          "2026-03-08 02:30:00",
          "2026-11-01 01:30:00",
          "2011-12-30 12:00:00",
          "2011-12-29 23:59:59",
          "2026-08-21 24:00:00.000",
          "2026-08-21 23:60:00.000",
          "2026-08-21 23:59:60.000"
        }) {
      texts.add(text);
    }
    return texts;
  }

  @Test
  void datesMatchTheSlowPathInManyZonesLocalesAndMasks() {
    String[] masks = {
      "yyyy-MM-dd",
      "yyyy-MM-dd HH:mm:ss.SSS",
      "yyyy/MM/dd HH:mm:ss",
      "yyyyMMdd",
      "yyyyMMddHHmmss",
      "dd.MM.yyyy",
      "HH:mm",
      "yyyy-MM-dd'T'HH:mm:ss",
      "y-M-d",
      "dd-MMM-yyyy",
      "yy-MM-dd"
    };
    Random random = new Random(2026);
    for (String zone : ZONES) {
      TimeZone.setDefault(TimeZone.getTimeZone(zone));
      for (Locale locale : LOCALES) {
        Locale.setDefault(locale);
        for (String mask : masks) {
          List<String> texts = dateTexts(random, mask);
          for (boolean lenient : new boolean[] {false, true}) {
            ValueMetaDate target = new ValueMetaDate("d");
            target.setConversionMask(mask);
            ValueMetaString source = source(mask);
            source.setDateFormatLenient(lenient);
            FastValueParser fast = FastValueParser.forConversion(target, source);
            int done = 0;
            for (String text : texts) {
              if (check(fast, target, source, text)) {
                done++;
              }
            }
            if (locale.equals(Locale.US) && "yyyy-MM-dd HH:mm:ss.SSS".equals(mask)) {
              assertTrue(done > texts.size() / 4, "fast path used in " + zone + ": " + done);
            }
          }
          SimpleDateFormat format = new SimpleDateFormat(mask);
          FastValueParser direct = FastValueParser.forDateFormat(format);
          if (direct != null) {
            for (String text : texts) {
              Object value = direct.parse(text);
              if (value != null) {
                Date expected = format.parse(text, new ParsePosition(0));
                assertEquals(
                    Objects.requireNonNull(expected).getTime(), ((Date) value).getTime(), text);
              }
            }
          }
        }
      }
    }
  }

  @Test
  void theFastPathIsUsedForTheUsualConfigurations() {
    Locale.setDefault(Locale.US);
    TimeZone.setDefault(TimeZone.getTimeZone("Europe/Brussels"));
    FastValueParser date =
        FastValueParser.forConversion(new ValueMetaDate("d"), source("yyyy-MM-dd"));
    assertNotNull(date);
    assertEquals(new Date(1_786_312_800_000L), date.parse("2026-08-10"));

    FastValueParser number =
        FastValueParser.forConversion(new ValueMetaNumber("n"), source("#.##"));
    assertNotNull(number);
    assertEquals(-6314.88, number.parse("-6314.88"));
    assertNotNull(FastValueParser.forConversion(new ValueMetaNumber("n"), source(null)));

    FastValueParser integer = FastValueParser.forConversion(new ValueMetaInteger("i"), source("#"));
    assertNotNull(integer);
    assertEquals(-42L, integer.parse("-42"));
  }

  @Test
  void configurationsThatNeedTheSlowPath() {
    Locale.setDefault(Locale.US);
    // a date without a mask, other types, other storage, other sources
    assertNull(FastValueParser.forConversion(new ValueMetaDate("d"), source(null)));
    assertNull(FastValueParser.forConversion(new ValueMetaTimestamp("t"), source("yyyy-MM-dd")));
    assertNull(FastValueParser.forConversion(new ValueMetaString("s"), source(null)));
    assertNull(FastValueParser.forConversion(new ValueMetaNumber("n"), new ValueMetaInteger("i")));
    ValueMetaString lazy = source("#");
    lazy.setStorageType(IValueMeta.STORAGE_TYPE_BINARY_STRING);
    lazy.setStorageMetadata(new ValueMetaString("s"));
    assertNull(FastValueParser.forConversion(new ValueMetaInteger("i"), lazy));
    // percentages, prefixes and integer-only parsing
    assertNull(FastValueParser.forConversion(new ValueMetaNumber("n"), source("#%")));
    assertNull(FastValueParser.forConversion(new ValueMetaNumber("n"), source("EUR #.##")));
    // month names, two digit years, unpadded fields, quoted text and time zones
    for (String mask : new String[] {"dd-MMM-yyyy", "yy-MM-dd", "y-M-d", "yyyy'T'", "HH:mm z"}) {
      assertNull(FastValueParser.forConversion(new ValueMetaDate("d"), source(mask)), mask);
    }
    // digits: the format reads one after a field as part of the field, and then rejects the text
    for (String mask : new String[] {"yyyyMMdd000000", "yyyyMMdd0", "yyyy0MM"}) {
      assertNull(FastValueParser.forConversion(new ValueMetaDate("d"), source(mask)), mask);
    }
    // Buddhist years
    assertNull(
        FastValueParser.forDateFormat(
            new SimpleDateFormat("yyyy-MM-dd", Locale.forLanguageTag("th-TH"))));
    // text the slow path converts or rejects
    FastValueParser number = FastValueParser.forConversion(new ValueMetaNumber("n"), source(null));
    assertNotNull(number);
    for (String text :
        new String[] {"", " 1", "1,000", "-0", "5.", "1e5", "+1", "1234567890123456789"}) {
      assertNull(number.parse(text), text);
    }
  }
}
