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

package org.apache.hop.mcp.harvest;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Finds the names of the tables in a SQL statement by the words they come after, such as {@code
 * FROM}. It is no parser of SQL: it is there for a Hop without one, see {@link TableFinder}.
 */
final class SqlTableScanner {

  /** The tables a statement reads and those it writes, changes or creates, as it names them. */
  record Tables(Set<String> inputs, Set<String> outputs) {
    boolean isEmpty() {
      return inputs.isEmpty() && outputs.isEmpty();
    }
  }

  private static final String STRING = "'(?:[^']|'')*'";
  private static final String STRING_WITH_ESCAPES = "'(?:[^'\\\\]|\\\\.|'')*'";

  /** Comments, then text, then quoted names, then words, then any other character. */
  private static final String TOKENS =
      "(?<skipped>\\s+|--[^\\n]*|/\\*.*?\\*/)"
          + "|(?<text>%s|\\d[\\w.]*)"
          + "|(?<quoted>\"(?:[^\"]|\"\")*\"|`[^`]*`|(?<![\\w\\])])\\[[^\\]]*])"
          + "|(?<word>[\\p{L}_#@$][\\p{L}\\p{N}_#@$]*)"
          + "|(?<other>.)";

  private static final Pattern STANDARD = pattern(STRING);
  private static final Pattern WITH_ESCAPES = pattern(STRING_WITH_ESCAPES);

  /** What can stand between a word such as INTO and the name of the table. */
  private static final Set<String> BEFORE_NAME =
      Set.of("TABLE", "VIEW", "ONLY", "LATERAL", "IF", "NOT", "EXISTS", "OVERWRITE");

  /** What a list of tables ends with, or what comes after a table in it other than its alias. */
  private static final Set<String> AFTER_TABLES =
      Set.of(
          "WHERE",
          "GROUP",
          "HAVING",
          "ORDER",
          "LIMIT",
          "OFFSET",
          "FETCH",
          "UNION",
          "EXCEPT",
          "INTERSECT",
          "MINUS",
          "WINDOW",
          "QUALIFY",
          "CONNECT",
          "START",
          "FOR",
          "SET",
          "VALUES",
          "SELECT",
          "ON",
          "USING",
          "WHEN",
          "RETURNING",
          "JOIN",
          "INNER",
          "LEFT",
          "RIGHT",
          "FULL",
          "CROSS",
          "NATURAL",
          "OUTER",
          "STRAIGHT_JOIN",
          "PIVOT",
          "UNPIVOT",
          "TABLESAMPLE");

  private record Token(String text, boolean name, boolean word) {
    /** A keyword of SQL, in upper case; no quoted name. */
    boolean is(String keyword) {
      return word && text.equalsIgnoreCase(keyword);
    }

    boolean in(Set<String> keywords) {
      return word && keywords.contains(text.toUpperCase(Locale.ROOT));
    }

    boolean is(char character) {
      return !name && text.length() == 1 && text.charAt(0) == character;
    }
  }

  private static final Token END = new Token("", false, false);

  private final List<Token> tokens;
  private final Set<String> withNames = new HashSet<>();
  private final Map<String, String> aliases = new HashMap<>();
  private final Set<String> inputs = new LinkedHashSet<>();
  private final Set<String> outputs = new LinkedHashSet<>();

  private int position;

  private SqlTableScanner(List<Token> tokens) {
    this.tokens = tokens;
  }

  /**
   * The tables of one statement.
   *
   * @param backslashEscapes whether a backslash in text escapes the character after it, as in MySQL
   */
  static Tables scan(String statement, boolean backslashEscapes) {
    SqlTableScanner scanner =
        new SqlTableScanner(tokens(statement, backslashEscapes ? WITH_ESCAPES : STANDARD));
    scanner.scan();
    return new Tables(scanner.inputs, scanner.outputs);
  }

  private static Pattern pattern(String string) {
    return Pattern.compile(TOKENS.formatted(string), Pattern.DOTALL);
  }

  private static List<Token> tokens(String statement, Pattern pattern) {
    List<Token> tokens = new ArrayList<>();
    Matcher matcher = pattern.matcher(statement);
    while (matcher.find()) {
      if (matcher.group("quoted") != null) {
        String quoted = matcher.group("quoted");
        tokens.add(new Token(quoted.substring(1, quoted.length() - 1), true, false));
      } else if (matcher.group("word") != null) {
        tokens.add(new Token(matcher.group("word"), true, true));
      } else if (matcher.group("text") != null) {
        tokens.add(new Token("''", false, false));
      } else if (matcher.group("other") != null) {
        tokens.add(new Token(matcher.group("other"), false, false));
      }
    }
    return tokens;
  }

  private Token token(int index) {
    return index >= 0 && index < tokens.size() ? tokens.get(index) : END;
  }

  private void scan() {
    findWithNames();
    List<Integer> deleted = new ArrayList<>();
    // Per open parenthesis: whether a query is in it, and not, say, the arguments of a function
    List<Boolean> queries = new ArrayList<>(List.of(true));
    for (position = 0; position < tokens.size(); position++) {
      Token token = token(position);
      Token before = token(position - 1);
      boolean starts = position == 0 || before.is('(') || before.is(')') || before.is("AS");
      if (token.is('(')) {
        Token next = token(position + 1);
        queries.add(next.is("SELECT") || next.is("WITH") || next.is('(') || next.is("DELETE"));
      } else if (token.is(')')) {
        if (queries.size() > 1) {
          queries.remove(queries.size() - 1);
        }
      } else if (token.is("FROM")) {
        if (before.is("DELETE")) {
          one(outputs);
        } else if (queries.get(queries.size() - 1) && !before.is("DISTINCT")) {
          list();
        }
      } else if (token.is("JOIN") || token.is("STRAIGHT_JOIN") || token.is("APPLY")) {
        one(inputs);
      } else if (token.is("USING") && (token(0).is("MERGE") || token(0).is("DELETE"))) {
        list();
      } else if (token.is("INTO") ? isInto(before) : starts && isWrite(token)) {
        one(outputs);
      } else if (starts
          && token.is("DELETE")
          && token(position + 1).name
          && !token(position + 1).is("FROM")) {
        // DELETE o FROM orders o
        deleted.add(position + 1);
      }
    }
    for (int index : deleted) {
      String name = token(index).text;
      outputs.add(aliases.getOrDefault(name.toUpperCase(Locale.ROOT), name));
    }
  }

  /**
   * Whether a table comes after INTO, and not, as in a procedure, a variable a row is read into.
   */
  private boolean isInto(Token before) {
    return before.is("INSERT")
        || before.is("MERGE")
        || before.is("COPY")
        || token(position + 1).is("TABLE")
        || token(0).is("SELECT")
        || token(0).is("WITH");
  }

  /** Whether a statement that starts with this writes, changes or creates the table after it. */
  private boolean isWrite(Token token) {
    if (token.is("UPDATE") || token.is("TRUNCATE") || token.is("COPY")) {
      return true;
    }
    if (token.is("CREATE") || token.is("DROP") || token.is("ALTER")) {
      // Up to TABLE or VIEW, as in CREATE OR REPLACE TEMPORARY VIEW
      for (int i = position + 1; i < position + 5; i++) {
        if (token(i).is("TABLE") || token(i).is("VIEW")) {
          position = i;
          return true;
        }
      }
    }
    return false;
  }

  /** The names a WITH clause gives to queries: these are no tables. */
  private void findWithNames() {
    boolean with = false;
    for (int i = 0; i < tokens.size(); i++) {
      with |= token(i).is("WITH");
      Token before = token(i - 1);
      if (with
          && token(i).name
          && (before.is("WITH") || before.is("RECURSIVE") || before.is(','))) {
        int next = i + 1;
        if (token(next).is('(')) {
          next = closing(next) + 1;
        }
        if (token(next).is("AS")) {
          next++;
          while (token(next).is("NOT") || token(next).is("MATERIALIZED")) {
            next++;
          }
          if (token(next).is('(')) {
            withNames.add(token(i).text.toUpperCase(Locale.ROOT));
          }
        }
      }
    }
  }

  private int closing(int open) {
    int depth = 0;
    for (int i = open; i < tokens.size(); i++) {
      if (token(i).is('(')) {
        depth++;
      } else if (token(i).is(')') && --depth == 0) {
        return i;
      }
    }
    return tokens.size();
  }

  /** The table after the word at the position. */
  private void one(Set<String> tables) {
    int next = position + 1;
    while (token(next).in(BEFORE_NAME)) {
      next++;
    }
    name(next, tables);
  }

  /** The tables after the word at the position, with commas between them. */
  private void list() {
    int next = position + 1;
    while (next < tokens.size()) {
      while (token(next).in(BEFORE_NAME)) {
        next++;
      }
      // A query in parentheses is found by itself
      next = token(next).is('(') ? closing(next) + 1 : name(next, inputs);
      // Its alias, a sample, a hint and so on
      while (next < tokens.size() && !token(next).is(',')) {
        if (token(next).in(AFTER_TABLES) || token(next).is(')') || token(next).is(';')) {
          return;
        }
        next = token(next).is('(') ? closing(next) + 1 : next + 1;
      }
      next++;
    }
  }

  /**
   * Add the name that starts at an index, unless it is one of a function or a WITH clause.
   *
   * @return the index after the name
   */
  private int name(int start, Set<String> tables) {
    if (!token(start).name || token(start).in(AFTER_TABLES)) {
      return start;
    }
    StringBuilder name = new StringBuilder(token(start).text);
    int next = start + 1;
    while (token(next).is('.') && (token(next + 1).name || token(next + 1).is('.'))) {
      if (token(next + 1).name) {
        name.append('.').append(token(next + 1).text);
        next += 2;
      } else {
        // The schema can be left out, as in warehouse..orders
        next++;
      }
    }
    boolean function = tables == inputs && token(next).is('(');
    boolean query =
        next == start + 1 && withNames.contains(name.toString().toUpperCase(Locale.ROOT));
    if (!function && !query) {
      tables.add(name.toString());
      int alias = token(next).is("AS") ? next + 1 : next;
      if (token(alias).name && !token(alias).in(AFTER_TABLES)) {
        aliases.put(token(alias).text.toUpperCase(Locale.ROOT), name.toString());
      }
    }
    return next;
  }
}
