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

package org.apache.hop.metadata.serializer.json;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import org.apache.hop.metadata.serializer.json.person.Person;
import org.apache.hop.metadata.serializer.json.person.interest.Music;
import org.apache.hop.metadata.serializer.json.person.interest.Running;
import org.apache.hop.metadata.serializer.memory.MemoryMetadataProvider;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * A key this version does not know, for example one written by a newer version of Hop, is skipped
 * with its whole value. The keys inside an unknown list or object are not read as keys of the
 * object around it (issue #10127). A parser that loses its place reads past the end of the input,
 * so each test has a time limit.
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
class JsonMetadataUnknownKeysTest {

  private final JsonMetadataParser<Person> parser =
      new JsonMetadataParser<>(Person.class, new MemoryMetadataProvider());

  @Test
  void anUnknownListBeforeTheKnownKeysIsSkipped() throws Exception {
    Person person =
        load(
            "{\"futureList\":[{\"name\":\"wrong\",\"age\":\"99\"},{\"name\":\"also wrong\"}],"
                + "\"name\":\"Person\",\"age\":\"51\"}");

    assertEquals("Person", person.getName());
    assertEquals("51", person.getAge());
  }

  @Test
  void anUnknownObjectBeforeTheKnownKeysIsSkipped() throws Exception {
    Person person =
        load(
            "{\"futureObject\":{\"name\":\"wrong\",\"nested\":{\"age\":\"99\"},\"list\":[1,2]},"
                + "\"name\":\"Person\",\"age\":\"51\"}");

    assertEquals("Person", person.getName());
    assertEquals("51", person.getAge());
  }

  @Test
  void anUnknownValueInsideANestedObjectIsSkipped() throws Exception {
    Person person =
        load(
            "{\"name\":\"Person\",\"address\":{\"futureObject\":{\"street\":\"wrong\"},"
                + "\"street\":\"Street\",\"number\":\"123\"},\"age\":\"51\"}");

    assertEquals("Person", person.getName());
    assertEquals("51", person.getAge());
    assertNotNull(person.getAddress());
    assertEquals("Street", person.getAddress().getStreet());
    assertEquals("123", person.getAddress().getNumber());
  }

  @Test
  void unknownPlainValuesAreSkipped() throws Exception {
    Person person =
        load(
            "{\"futureText\":\"wrong\",\"futureNumber\":12,\"futureFlag\":true,"
                + "\"futureNull\":null,\"name\":\"Person\",\"age\":\"51\"}");

    assertEquals("Person", person.getName());
    assertEquals("51", person.getAge());
  }

  /** An object loaded from its type key, as "rdbms": { "POSTGRESQL": { ... } } is. */
  @Test
  void anObjectLoadedFromItsTypeKeyKeepsItsKeys() throws Exception {
    Person person =
        load(
            "{\"name\":\"Person\",\"mainInterest\":{\"running\":{\"name\":\"Marathon\","
                + "\"description\":\"42 km\"}},\"interests\":[{\"music\":{\"name\":\"Jazz\"}},"
                + "{\"running\":{\"name\":\"5k\"}}],\"age\":\"51\"}");

    Running running = assertInstanceOf(Running.class, person.getMainInterest());
    assertEquals("Marathon", running.getName());
    assertEquals("42 km", running.getDescription());
    assertEquals(2, person.getInterests().size());
    assertEquals("Jazz", assertInstanceOf(Music.class, person.getInterests().get(0)).getName());
    assertEquals("5k", assertInstanceOf(Running.class, person.getInterests().get(1)).getName());
    assertEquals("51", person.getAge());
  }

  @Test
  void anUnknownListInsideAnObjectLoadedFromItsTypeKeyIsSkipped() throws Exception {
    Person person =
        load(
            "{\"name\":\"Person\",\"mainInterest\":{\"running\":{\"futureList\":"
                + "[{\"name\":\"wrong\"}],\"futureObject\":{\"name\":\"wrong\"},"
                + "\"name\":\"Marathon\",\"description\":\"42 km\"}},\"age\":\"51\"}");

    Running running = assertInstanceOf(Running.class, person.getMainInterest());
    assertEquals("Marathon", running.getName());
    assertEquals("42 km", running.getDescription());
    assertEquals("51", person.getAge());
  }

  private Person load(String json) throws Exception {
    try (JsonParser jsonParser = new JsonFactory().createParser(json)) {
      jsonParser.nextToken();
      return parser.loadJsonObject(Person.class, jsonParser);
    }
  }
}
