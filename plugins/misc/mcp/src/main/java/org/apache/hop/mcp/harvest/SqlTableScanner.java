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

  /**
   * The tables of a statement, as it names them.
   *
   * @param inputs those it reads
   * @param outputs those it writes, changes or creates
   * @param complete whether these are all: false when there are none, or none for what it writes
   */
  record Tables(Set<String> inputs, Set<String> outputs, boolean complete) {
    boolean isEmpty() {
      return inputs.isEmpty() && outputs.isEmpty();
    }
  }

  // The quantifiers are possessive: others take a stack frame per character of a long text
  private static final String STRING = "'(?:[^']++|'')*+'";
  private static final String STRING_WITH_ESCAPES = "'(?:[^'\\\\]++|\\\\.|'')*+'";

  /** Comments, then text, then quoted names, then words, then any other character. */
  private static final String TOKENS =
      "(?<skipped>\\s+|--[^\\n]*|/\\*.*?\\*/)"
          + "|(?<text>%s|\\d[\\w.]*)"
          + "|(?<quoted>\"(?:[^\"]++|\"\")*+\"|`[^`]*`|(?<![\\w\\])])\\[[^\\]]*])"
          + "|(?<word>[\\p{L}_#@$][\\p{L}\\p{N}_#@$]*)"
          + "|(?<other>.)";

  private static final Pattern STANDARD = pattern(STRING);
  private static final Pattern WITH_ESCAPES = pattern(STRING_WITH_ESCAPES);

  /** What a statement that writes rows starts with. */
  private static final Set<String> WRITES =
      Set.of("INSERT", "REPLACE", "UPSERT", "MERGE", "UPDATE", "DELETE");

  /** What can follow those to say how to write, as in INSERT IGNORE INTO. */
  private static final Set<String> MODIFIERS =
      Set.of(
          "ALL",
          "FIRST",
          "IGNORE",
          "OVERWRITE",
          "LOW_PRIORITY",
          "HIGH_PRIORITY",
          "DELAYED",
          "QUICK",
          "PERCENT");

  /** What can stand between a word such as INSERT or FROM and the name of the table. */
  private static final Set<String> BEFORE_NAME =
      Set.of("INTO", "TABLE", "VIEW", "ONLY", "LATERAL", "IF", "NOT", "EXISTS");

  /** What a list of tables ends with, or what comes after a table in it other than its alias. */
  private static final Set<String> AFTER_TABLES =
      Set.of(
          "FROM",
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

  private static final Token TEXT = new Token("''", false, false);
  private static final Token END = new Token("", false, false);

  private final List<Token> tokens;
  private final Set<String> withNames = new HashSet<>();
  private final Map<String, String> aliases = new HashMap<>();
  private final Set<String> inputs = new LinkedHashSet<>();
  private final Set<String> outputs = new LinkedHashSet<>();

  /** What UPDATE and DELETE name: a table, or its alias, as in UPDATE o SET n = 1 FROM orders o. */
  private final Set<String> changed = new LinkedHashSet<>();

  private int position;

  private SqlTableScanner(List<Token> tokens) {
    this.tokens = tokens;
    dropModifiers();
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
    return scanner.tables();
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
        tokens.add(TEXT);
      } else if (matcher.group("other") != null) {
        tokens.add(new Token(matcher.group("other"), false, false));
      }
    }
    return tokens;
  }

  private Token token(int index) {
    return index >= 0 && index < tokens.size() ? tokens.get(index) : END;
  }

  /** Leaves INSERT INTO of INSERT OR REPLACE INTO, and DELETE FROM of DELETE TOP (10) FROM. */
  private void dropModifiers() {
    for (int i = 0; i < tokens.size(); i++) {
      if (token(i).in(WRITES)) {
        int end = i + 1;
        while (token(end).in(MODIFIERS) || token(end).is("OR") || token(end).is("TOP")) {
          if (token(end).is("OR")) {
            end++;
          } else if (token(end).is("TOP")) {
            end = token(end + 1).is('(') ? closing(end + 1) : end + 1;
          }
          end++;
        }
        if (end > i + 1) {
          tokens.subList(i + 1, Math.min(end, tokens.size())).clear();
        }
      }
    }
  }

  private void scan() {
    findWithNames();
    // The last word that says what is done
    Token verb = END;
    // Per open parenthesis: whether a query is in it, and not, say, the arguments of a function
    List<Boolean> queries = new ArrayList<>(List.of(true));
    for (position = 0; position < tokens.size(); position++) {
      Token token = token(position);
      Token before = token(position - 1);
      boolean starts =
          position == 0
              || before.is('(')
              || before.is(')')
              || before.is("AS")
              || before.is("BEGIN");
      if (token.is("SELECT") || token.is("RETURNING") || token.in(WRITES)) {
        verb = token;
      }
      if (token.is('(')) {
        queries.add(isQuery(position + 1));
      } else if (token.is(')')) {
        if (queries.size() > 1) {
          queries.remove(queries.size() - 1);
        }
      } else if (token.is("FROM")) {
        if (before.is("DELETE")) {
          list(changed, changed);
        } else if (queries.get(queries.size() - 1) && !before.is("DISTINCT")) {
          list(inputs, inputs);
        }
      } else if (token.is("JOIN") || token.is("STRAIGHT_JOIN") || token.is("APPLY")) {
        one(inputs);
      } else if (token.is("USING") && (verb.is("MERGE") || verb.is("DELETE"))) {
        list(inputs, inputs);
      } else if (starts && token.is("DELETE")) {
        // DELETE o FROM orders o
        list(changed, changed);
      } else if (starts && token.is("UPDATE")) {
        // UPDATE orders, old SET orders.n = old.n
        list(changed, inputs);
      } else if (starts && isWrite(token) || isInto(token, before) && !verb.is("RETURNING")) {
        one(outputs);
      }
    }
    for (String name : changed) {
      outputs.add(aliases.getOrDefault(name.toUpperCase(Locale.ROOT), name));
    }
  }

  private Tables tables() {
    boolean complete = !outputs.isEmpty() || !inputs.isEmpty() && !writes();
    return new Tables(inputs, outputs, complete);
  }

  /** Whether the statement writes rows, also when that comes after something else in it. */
  private boolean writes() {
    for (int i = 0; i < tokens.size() && !token(0).is("SELECT"); i++) {
      Token before = token(i - 1);
      // Not a lock, as in FOR UPDATE, nor CREATE OR REPLACE
      if (token(i).in(WRITES) && !isFunction(i) && !before.is("FOR") && !before.is("OR")) {
        return true;
      }
    }
    return false;
  }

  /** Whether it is REPLACE('a', 'b', 'c'), and not what a statement starts with. */
  private boolean isFunction(int index) {
    return token(index).is("REPLACE") && token(index + 1).is('(');
  }

  private boolean isQuery(int index) {
    Token token = token(index);
    return token.is("SELECT")
        || token.is("WITH")
        || token.is('(')
        || token.in(WRITES) && !isFunction(index);
  }

  /**
   * Whether the table that a statement writes comes after this, and not, as in a procedure, a
   * variable that a row is read into.
   */
  private boolean isInto(Token token, Token before) {
    if (token.is("TABLE")) {
      return before.is("INSERT");
    }
    return token.is("INTO")
        && (before.in(WRITES)
            || before.is("COPY")
            || token(position + 1).is("TABLE")
            || token(0).is("SELECT")
            || token(0).is("WITH")
            || token(0).is("INSERT"));
  }

  /** Whether a statement that starts with this writes or creates the table after it. */
  private boolean isWrite(Token token) {
    if (token.in(WRITES) || token.is("TRUNCATE") || token.is("COPY")) {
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
  private void list(Set<String> first, Set<String> others) {
    Set<String> tables = first;
    int next = position + 1;
    while (next < tokens.size()) {
      while (token(next).in(BEFORE_NAME)) {
        next++;
      }
      // A query in parentheses is found by itself
      next = token(next).is('(') ? closing(next) + 1 : name(next, tables);
      // Its alias, a sample, a hint and so on
      while (next < tokens.size() && !token(next).is(',')) {
        if (token(next).in(AFTER_TABLES) || token(next).is(')') || token(next).is(';')) {
          return;
        }
        next = token(next).is('(') ? closing(next) + 1 : next + 1;
      }
      next++;
      tables = others;
    }
  }

  /**
   * Add the name that starts at an index, unless it is one of a function, a WITH clause, a variable
   * or, as in INTO OUTFILE 'orders.csv', a file.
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
    boolean file = token(next) == TEXT;
    boolean variable = token(start).word && token(start).text.startsWith("@");
    if (!function && !query && !file && !variable) {
      tables.add(name.toString());
      int alias = token(next).is("AS") ? next + 1 : next;
      if (token(alias).name && !token(alias).in(AFTER_TABLES)) {
        aliases.put(token(alias).text.toUpperCase(Locale.ROOT), name.toString());
      }
    }
    return next;
  }
}
