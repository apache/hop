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

package org.apache.hop.spark.core;

import java.util.ArrayList;
import java.util.List;
import org.apache.commons.lang3.StringUtils;
import org.apache.hop.core.Condition;
import org.apache.hop.core.Const;
import org.apache.hop.core.exception.HopException;
import org.apache.hop.core.row.IRowMeta;
import org.apache.hop.core.row.IValueMeta;
import org.apache.spark.sql.Column;
import org.apache.spark.sql.functions;

/**
 * A Hop condition as a Spark column that is true or false, never null, the way {@link
 * Condition#evaluate} decides: nulls (Hop's, so an empty string too) sort first in comparisons,
 * Smaller is false for a null field, regular expressions and LIKE match the whole value, IN LIST
 * splits on ';', composites are evaluated left to right. A condition that can't be expressed
 * exactly (a comparison that needs Hop's conversion between types, case-insensitive or collated
 * strings, a field sorted descending) throws {@link NotTranslatable}.
 */
public final class SparkConditions {

  /** The condition has no exact Spark equivalent. */
  public static class NotTranslatable extends HopException {
    public NotTranslatable(String message) {
      super(message);
    }
  }

  private SparkConditions() {}

  public static Column toColumn(Condition condition, IRowMeta rowMeta) throws HopException {
    return translate(condition, SparkHopColumns.normal(rowMeta));
  }

  private static Column translate(Condition condition, IRowMeta rowMeta) throws HopException {
    Column result;
    if (condition.isAtomic()) {
      result = atomic(condition, rowMeta);
    } else {
      List<Condition> children = condition.getChildren();
      result = translate(children.get(0), rowMeta);
      for (int i = 1; i < children.size(); i++) {
        Condition child = children.get(i);
        Column next = translate(child, rowMeta);
        result =
            switch (child.getOperator()) {
              case OR -> result.or(next);
              case AND -> result.and(next);
              case OR_NOT -> result.or(functions.not(next));
              case AND_NOT -> result.and(functions.not(next));
              case XOR -> result.notEqual(next);
              // Ignored by evaluate as well
              default -> result;
            };
      }
    }
    return condition.isNegated() ? functions.not(result) : result;
  }

  /**
   * The atomic condition as a Spark expression, or else Hop's own evaluation of it as a Spark
   * function. A field that isn't in the row stays untranslatable: the transforms refuse it.
   */
  private static Column atomic(Condition condition, IRowMeta rowMeta) throws HopException {
    try {
      return expression(condition, rowMeta);
    } catch (FieldNotInRow e) {
      throw e;
    } catch (NotTranslatable e) {
      IValueMeta left = rowMeta.searchValueMeta(condition.getLeftValueName());
      String rightName = condition.getRightValueName();
      IValueMeta right = StringUtils.isEmpty(rightName) ? null : rowMeta.searchValueMeta(rightName);
      if (right != null && right.getName().equals(left.getName())) {
        // One field on both sides
        right = null;
      }
      if (sortFlags(left) || sortFlags(right)) {
        throw e;
      }
      return SparkHopCondition.column(condition, left, right);
    }
  }

  /**
   * Whether a sort set how the field compares: descending, case-insensitive, with a collator or
   * ignoring white space. Hop's compare follows these flags, but the fields the planner sees have
   * them where the rows Hop's transform gets don't (a filter after a descending Sort rows compares
   * as ascending in Hop), so Hop's own evaluation on the planner's fields would give other rows.
   * Such conditions run as Hop's transform.
   */
  private static boolean sortFlags(IValueMeta valueMeta) {
    return valueMeta != null
        && (valueMeta.isSortedDescending()
            || valueMeta.isCaseInsensitive()
            || valueMeta.isIgnoreWhitespace()
            || valueMeta.isString() && !valueMeta.isCollatorDisabled());
  }

  /** A field the condition names isn't in the row. */
  private static final class FieldNotInRow extends NotTranslatable {
    FieldNotInRow(String message) {
      super(message);
    }
  }

  private static Column expression(Condition condition, IRowMeta rowMeta) throws HopException {
    Condition.Function function = condition.getFunction();
    if (function == Condition.Function.TRUE) {
      return functions.lit(true);
    }
    String leftName = condition.getLeftValueName();
    IValueMeta left = StringUtils.isEmpty(leftName) ? null : rowMeta.searchValueMeta(leftName);
    if (left == null) {
      // evaluate returns false before it negates; the transforms refuse the condition anyway
      throw new FieldNotInRow("field '" + leftName + "' is not in the row");
    }
    if (left.isSortedDescending()) {
      throw new NotTranslatable("field '" + leftName + "' compares as sorted descending");
    }
    Column l = SparkHopColumns.col(leftName);
    Column leftNull = SparkHopColumns.isNull(l, left);

    // The right side: a field of the row, a constant, or nothing
    String rightName = condition.getRightValueName();
    IValueMeta rightMeta = null;
    Object rightData = null;
    Column r = null;
    Column rightNull;
    if (StringUtils.isNotEmpty(rightName)) {
      rightMeta = rowMeta.searchValueMeta(rightName);
      if (rightMeta == null) {
        throw new FieldNotInRow("field '" + rightName + "' is not in the row");
      }
      r = SparkHopColumns.col(rightName);
      rightNull = SparkHopColumns.isNull(r, rightMeta);
    } else if (condition.getRightValue() != null) {
      rightMeta = condition.getRightValue().createValueMeta();
      rightData = condition.getRightValue().createValueData();
      rightNull = functions.lit(rightMeta.isNull(rightData));
    } else {
      rightNull = functions.lit(true);
    }

    return switch (function) {
      case NULL -> leftNull;
      case NOT_NULL -> functions.not(leftNull);
      case EQUAL, NOT_EQUAL, SMALLER, SMALLER_EQUAL, LARGER, LARGER_EQUAL ->
          comparison(function, left, l, leftNull, rightMeta, rightData, r, rightNull);
      case REGEXP -> wholeMatch(left, l, leftNull, rightMeta, rightData, r, false);
      case LIKE -> wholeMatch(left, l, leftNull, rightMeta, rightData, r, true);
      case CONTAINS, STARTS_WITH, ENDS_WITH ->
          substring(function, left, l, rightMeta, rightData, r);
      case IN_LIST -> inList(left, l, rightMeta, rightData, r);
      default -> throw new NotTranslatable("function " + function + " has no Spark expression");
    };
  }

  /** As IValueMeta.compare(left, rightMeta, right): the right value in the left field's type. */
  private static Column comparison(
      Condition.Function function,
      IValueMeta left,
      Column l,
      Column leftNull,
      IValueMeta rightMeta,
      Object rightData,
      Column r,
      Column rightNull)
      throws HopException {
    if (!exactlyComparable(left)) {
      throw new NotTranslatable("field '" + left.getName() + "' compares with Hop's own rules");
    }
    Column right;
    if (r != null) {
      if (rightMeta.getType() != left.getType()) {
        throw new NotTranslatable("comparing two types needs Hop's conversion");
      }
      right = SparkHopColumns.as(r, left);
    } else if (rightMeta != null) {
      if (left.isInteger() && rightMeta.isNumber()) {
        // IValueMeta.compare compares an Integer with a Number as Numbers
        throw new NotTranslatable("an Integer compares with a Number as Numbers");
      }
      Object converted = left.convertData(rightMeta, rightData);
      rightNull = functions.lit(left.isNull(converted));
      right = SparkHopColumns.literal(left, converted);
    } else {
      right = SparkHopColumns.literal(left, null);
    }
    Column bothNull = leftNull.and(rightNull);
    Column noneNull = functions.not(leftNull).and(functions.not(rightNull));
    Column leftOnly = functions.not(leftNull).and(rightNull);
    Column l2 = SparkHopColumns.as(l, left);
    Column result =
        switch (function) {
          case EQUAL -> bothNull.or(noneNull.and(l2.equalTo(right)));
          case NOT_EQUAL -> functions.not(bothNull.or(noneNull.and(l2.equalTo(right))));
          case LARGER -> leftOnly.or(noneNull.and(l2.gt(right)));
          case LARGER_EQUAL -> bothNull.or(leftOnly).or(noneNull.and(l2.geq(right)));
          case SMALLER -> noneNull.and(l2.lt(right));
          case SMALLER_EQUAL -> noneNull.and(l2.leq(right));
          default -> throw new NotTranslatable("not a comparison: " + function);
        };
    return functions.coalesce(result, functions.lit(false));
  }

  /** Types whose Hop comparison is Spark's ordering. */
  public static boolean exactlyComparable(IValueMeta valueMeta) {
    return switch (valueMeta.getType()) {
      case IValueMeta.TYPE_STRING ->
          valueMeta.isCollatorDisabled()
              && !valueMeta.isCaseInsensitive()
              && !valueMeta.isIgnoreWhitespace()
              && SparkHopColumns.isReadAsIs(valueMeta);
      case IValueMeta.TYPE_INTEGER,
          IValueMeta.TYPE_NUMBER,
          IValueMeta.TYPE_BIGNUMBER,
          IValueMeta.TYPE_BOOLEAN,
          IValueMeta.TYPE_DATE,
          IValueMeta.TYPE_TIMESTAMP ->
          true;
      default -> false;
    };
  }

  /** The text of the right side for the string functions: a constant String only. */
  private static String rightText(IValueMeta rightMeta, Object rightData, Column r)
      throws HopException {
    if (r != null || rightMeta == null || rightData == null) {
      throw new NotTranslatable("the string functions take a constant here");
    }
    return rightMeta.getCompatibleString(rightData);
  }

  private static void requireString(IValueMeta left) throws NotTranslatable {
    if (!left.isString() || !SparkHopColumns.isReadAsIs(left)) {
      throw new NotTranslatable("field '" + left.getName() + "' isn't a plain String");
    }
  }

  private static Column wholeMatch(
      IValueMeta left,
      Column l,
      Column leftNull,
      IValueMeta rightMeta,
      Object rightData,
      Column r,
      boolean like)
      throws HopException {
    requireString(left);
    String regex = rightText(rightMeta, rightData, r);
    if (like) {
      regex = regex.replace("%", ".*").replace("?", ".");
    }
    // Pattern.matches: the whole value; rlike finds, so anchor it
    Column matches = l.rlike("\\A(?:" + regex + ")\\z");
    return functions.coalesce(functions.not(leftNull).and(matches), functions.lit(false));
  }

  private static Column substring(
      Condition.Function function,
      IValueMeta left,
      Column l,
      IValueMeta rightMeta,
      Object rightData,
      Column r)
      throws HopException {
    requireString(left);
    String text = rightText(rightMeta, rightData, r);
    Column result =
        switch (function) {
          case CONTAINS -> l.isNotNull().and(l.contains(text));
          case STARTS_WITH -> l.isNotNull().and(l.startsWith(text));
          // evaluate: an empty value doesn't end with anything
          default -> l.isNotNull().and(l.notEqual("")).and(l.endsWith(text));
        };
    return functions.coalesce(result, functions.lit(false));
  }

  private static Column inList(
      IValueMeta left, Column l, IValueMeta rightMeta, Object rightData, Column r)
      throws HopException {
    requireString(left);
    if (r != null || rightMeta == null) {
      throw new NotTranslatable("IN LIST takes a constant here");
    }
    String[] list = Const.splitString(rightMeta.getString(rightData), ';', true);
    List<Object> values = new ArrayList<>();
    for (String value : list) {
      values.add(value == null ? null : value.replace("\\", ""));
    }
    if (values.contains(null)) {
      throw new NotTranslatable("IN LIST with an empty entry");
    }
    return functions.coalesce(l.isNotNull().and(l.isin(values.toArray())), functions.lit(false));
  }
}
